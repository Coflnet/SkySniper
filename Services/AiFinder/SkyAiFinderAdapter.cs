using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using Coflnet.Sky.AIFinder;
using Coflnet.Sky.AIFinder.Features;
using Coflnet.Sky.Core;
using Microsoft.Extensions.Logging;
using TrackerFlip = Coflnet.Sky.FlipTracker.Client.Model.ComplicatedFlip;

namespace Coflnet.Sky.Sniper.Services;

#nullable enable

/// <summary>The AI finder of SkyAIFinder, fed with this sniper's values. Only compiled when that repository is next to this one.</summary>
public sealed class SkyAiFinderAdapter : IAiFinder, IDisposable
{
    private static readonly TimeSpan SummaryInterval = TimeSpan.FromHours(1);
    private static readonly TimeSpan ContextInterval = TimeSpan.FromMinutes(10);
    private readonly ISelfLearningFlipFinderService model;
    private readonly AiFeatureExtractor extractor;
    private readonly SniperService sniper;
    private readonly ILogger<SkyAiFinderAdapter> logger;
    private readonly AiFinderSettings settings;
    private readonly Action<string> report;
    private readonly Func<string?> currentMayor;
    private readonly AiFlipWorker worker;
    private readonly ItemDetails? itemDetails;
    private readonly Func<string, ISoldAuctionSource>? soldAuctions;
    private readonly Func<bool> costsReady;
    private readonly bool publishFlips;
    private readonly List<Timer> timers = new();
    private Action<LowPricedAuction>? onCandidate;
    private int started;

    /// <param name="report">Where the summary lines go; the logger when null</param>
    /// <param name="currentMayor">The mayor the training instance shares with the instances that only load models</param>
    /// <param name="costsReady">Whether the modifier costs the finder caps premiums at are known; until then nothing is valued or observed (default: always)</param>
    /// <param name="soldAuctions">Where a tag's sold auctions are replayed from; the auction database when null and <paramref name="itemDetails"/> is set</param>
    public SkyAiFinderAdapter(ISelfLearningFlipFinderService model, AiFlipFinder flipFinder, AiFeatureExtractor extractor, SniperService sniper,
        ItemDetails? itemDetails, ILogger<SkyAiFinderAdapter> logger, AiFinderSettings settings, Action<string>? report = null, Func<string?>? currentMayor = null,
        Func<string, ISoldAuctionSource>? soldAuctions = null, Func<bool>? costsReady = null, bool publishFlips = true)
    {
        this.costsReady = costsReady ?? (() => true);
        this.model = model;
        this.extractor = extractor;
        this.sniper = sniper;
        this.logger = logger;
        this.settings = settings;
        this.report = report ?? (line => logger.LogInformation("{Line}", line));
        this.currentMayor = currentMayor ?? (() => null);
        this.publishFlips = publishFlips;
        worker = new AiFlipWorker(publishFlips ? flipFinder.Check : CheckWithoutPublishing,
            tag => this.costsReady() && model.IsRelevantItem(tag), logger, settings.Worker);
        this.itemDetails = itemDetails;
        this.soldAuctions = soldAuctions ?? DatabaseSales(itemDetails, LearnsFromResales);

        LowPricedAuction? CheckWithoutPublishing(SaveAuction auction)
        {
            if (flipFinder.Check(auction) is { } flip)
                onCandidate?.Invoke(flip);
            // The worker counts every returned flip towards publication latency.
            return null;
        }
    }

    private static Func<string, ISoldAuctionSource>? DatabaseSales(ItemDetails? itemDetails, bool withBuyers)
        => itemDetails == null ? null : tag => new HypixelSoldAuctionSource(new HypixelContext(), itemDetails.GetItemIdForTag(tag), withBuyers);

    public static string VariantName => "SkyAIFinder " + typeof(AiFlipFinder).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;

    public string Variant => VariantName;

    public bool Active => true;

    public IEnumerable<string> ModelTags => model.GetModelStats().Keys;

    public IReadOnlyList<string> ActiveTags => settings.Model.ActiveTags.Order(StringComparer.Ordinal).ToList();

    public bool LearnsFromResales => settings.Model.DownwardResaleWeight > 0;

    public void Start(Action<LowPricedAuction> publish, Func<bool>? pause = null, Action<LowPricedAuction>? onCandidate = null)
    {
        if (Interlocked.Exchange(ref started, 1) == 1)
            return;
        this.onCandidate = onCandidate;
        report($"AI finder settings: {settings.Describe()}; sniper values asked: {extractor.AsksSniper}; publishes flips: {publishFlips}");
        if (FeatureWriter.NumberFormatProblem() is { } problem)
            logger.LogWarning("AI finder: {Problem}", problem);
        worker.Start(publish + onCandidate, pause);
        sniper.AuctionTested += auction => worker.Enqueue(auction);
        model.StartLoading(pause, took => { report($"AI finder read the stored models in {took.TotalSeconds:0.0} s"); Summarize(); });
        timers.Add(new Timer(_ => Summarize(), null, SummaryInterval, SummaryInterval));
        if (model.Trains)
            timers.Add(new Timer(_ => ShareContext(), null, TimeSpan.Zero, ContextInterval));
    }

    private void Summarize() => report(AiFinderCounters.Summary(Variant, model.GetModelStats().Values.Count(s => s.ModelLoaded)));

    private void ShareContext() => ShareContext(model, currentMayor, logger);

    /// <summary>Shares the mayor with the loading instances; without a known mayor the last shared context stays</summary>
    internal static void ShareContext(ISelfLearningFlipFinderService model, Func<string?> currentMayor, ILogger logger)
    {
        try
        {
            if (currentMayor() is not { } mayor)
                return;
            model.ShareContextAsync(mayor).GetAwaiter().GetResult();
        }
        catch (Exception e)
        {
            logger.LogWarning(e, "AI finder could not share its context");
        }
    }

    /// <summary>
    /// A sold auction: the training instance learns from it; an instance that only loads models moves its price levels and
    /// clean prices with it, so its estimates follow the newest sales between model reloads
    /// </summary>
    public Task AddSale(SaveAuction auction)
    {
        if (!model.IsRelevantItem(auction.Tag))
            return Task.CompletedTask;
        if (model.Trains)
        {
            // The bulk load already reads the indexed item ID needed by the per-tag history replay.
            if (auction.ItemId > 0)
                itemDetails?.TagLookup.TryAdd(auction.Tag, auction.ItemId);
            return model.TrainAsync(extractor.Extract(auction));
        }
        if (costsReady() && CanMoveServedModel(auction))
            model.ObserveSale(extractor.Extract(auction));
        return Task.CompletedTask;
    }

    /// <summary>
    /// A sale moves only models fit before it ended, and an instance that only loads models serves none older than the
    /// maximum model age, so older sales (most of a history load) are not worth valuing
    /// </summary>
    private bool CanMoveServedModel(SaveAuction auction) => auction.End > DateTime.UtcNow - settings.Model.MaxModelAge;

    public IDisposable BeginReplay(string tag) => model.BeginReplay(tag);

    public async Task<AiEstimate?> Estimate(SaveAuction auction)
    {
        if (!costsReady() || !model.IsRelevantItem(auction.Tag))
            return null;
        var sample = extractor.Extract(auction);
        var estimate = await model.EstimateAsync(sample);
        if (estimate == null)
            return null;
        return new AiEstimate(estimate.EstimatedValue, estimate.ModelReady, estimate.SampleCount, estimate.HeldOut, sample);
    }

    public Task Retrain(string tag, CancellationToken cancellationToken, DateTime totalStart, Func<SaveAuction, Task> addSale)
        => Replay(tag, totalStart, addSale, cancellationToken);

    public Task ReplayHistory(string tag, CancellationToken cancellationToken)
        => Replay(tag, DateTime.UtcNow - settings.Model.ForTag(tag).StoreWindow, AddSale, cancellationToken);

    /// <summary>Feeds the tag's sold auctions since <paramref name="start"/> to <paramref name="addSale"/> inside its replay scope</summary>
    private async Task Replay(string tag, DateTime start, Func<SaveAuction, Task> addSale, CancellationToken cancellationToken)
    {
        if (!model.Trains || soldAuctions == null || !model.IsRelevantItem(tag))
            return;
        using var scope = model.BeginReplay(tag);
        var source = soldAuctions(tag);
        using var ownedSource = source as IDisposable;
        var fed = await new TrainingReplay(source, addSale, logger).Run(tag, cancellationToken, start);
        logger.LogInformation("AI finder replayed {Count} sales of {Tag}", fed, tag);
    }

    public Task TrainFromTracker(IEnumerable<TrackerFlip>? flips) => model.TrainBatchAsync(flips?.Select(f => f.ToSample()) ?? []);

    public IEnumerable<object> GetModelStats() => model.GetModelStats().Values.Select(s => new
    {
        s.Tag,
        FeatureNames = s.FeatureNames,
        s.SampleCount,
        s.ModelLoaded,
        s.HeldOut,
        s.TrainedAt
    });

    public Task PersistModel(string? tag) => model.PersistModelAsync(tag);

    public void Dispose()
    {
        foreach (var timer in timers)
            timer.Dispose();
        worker.Dispose();
    }
}
