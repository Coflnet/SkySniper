using NUnit.Framework;
using Coflnet.Sky.Core;
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Data.Common;
using Coflnet.Sky.Sniper.Models;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging.Abstractions;
using AwesomeAssertions;

namespace Coflnet.Sky.Sniper.Services;
public class InternalDataLoaderTest
{
    [Test]
    public void ComparesToOldest()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string>()).Build();
        var loader = new InternalDataLoader(null, config, null, null, null, null, null, null, null);
        var references = new ConcurrentQueue<ReferencePrice>();
        var sample = new ReferencePrice() { Day = SniperService.GetDay(DateTime.UtcNow - TimeSpan.FromDays(5)), Price = 1000, Seller = 1, AuctionId = 1 };
        for (int i = 0; i < 15; i++)
        {
            references.Enqueue(sample);
        }
        Assert.That(!loader.ShouldAuctionBeIncluded(new SaveAuction() { End = DateTime.UtcNow - TimeSpan.FromDays(10) }, references));
        Assert.That(loader.ShouldAuctionBeIncluded(new SaveAuction() { End = DateTime.UtcNow - TimeSpan.FromDays(1) }, references));
    }

    /// <summary>The loader needs several queries, a sale made between them must not shift the data of the others</summary>
    [Test]
    public async Task PastSalesKeepTheirDataWhenAnotherAuctionSellsWhileLoading()
    {
        using var connection = new SqliteConnection("DataSource=:memory:");
        connection.Open();
        connection.CreateCollation("ascii_bin", string.CompareOrdinal); // the MySQL collation of one column
        var options = new DbContextOptionsBuilder<HypixelContext>().UseSqlite(connection);
        using var writer = new HypixelContext(options.Options);
        writer.Database.ExecuteSqlRaw(writer.Database.GenerateCreateScript().Replace("MEDIUMINT(9)", "INTEGER")); // SQLite only counts up INTEGER keys
        const string buyer = "1abc0000000000000000000000000000";
        const string other = "2def0000000000000000000000000000";
        writer.Auctions.AddRange(Sale(2, buyer), Sale(3, other), Sale(4, buyer));
        writer.SaveChanges();
        using var context = new HypixelContext(options.AddInterceptors(new BeforeSecondQuery(() =>
        {
            writer.Auctions.Add(Sale(1, other));
            writer.SaveChanges();
        })).Options);

        var sold = await InternalDataLoader.LoadSold(context.Auctions, CancellationToken.None);

        sold.Select(s => (s.Id, s.Bids.Single().Bidder, s.Enchantments.Single().Level))
            .Should().BeEquivalentTo([(2, buyer, (byte)2), (3, other, (byte)3), (4, buyer, (byte)4)]);

        var sniper = new SniperService(null, null, NullLogger<SniperService>.Instance, null);
        var bucket = new ReferenceAuctions();
        foreach (var sale in sold)
            sniper.AddAuctionToBucket(sale, true, bucket);
        SniperService.ApplyAntiMarketManipulation(bucket).Select(r => r.Buyer)
            .Should().BeEquivalentTo([(short)0x1abc, (short)0x2def]);
    }

    private static SaveAuction Sale(int id, string buyer) => new()
    {
        Id = id,
        UId = id,
        SellerId = id,
        Uuid = id.ToString(),
        Bin = true,
        HighestBidAmount = 1000,
        Bids = [new() { Bidder = buyer, Amount = 1000 }],
        Enchantments = [new(Enchantment.EnchantmentType.sharpness, (byte)id)]
    };

    private class BeforeSecondQuery(Action action) : DbCommandInterceptor
    {
        private int queries;

        public override ValueTask<InterceptionResult<DbDataReader>> ReaderExecutingAsync(DbCommand command, CommandEventData eventData,
            InterceptionResult<DbDataReader> result, CancellationToken cancellationToken = default)
        {
            if (++queries == 2)
                action();
            return base.ReaderExecutingAsync(command, eventData, result, cancellationToken);
        }
    }

    /// <summary>Listeners that stand down while new auctions are processed see each batch as in flight until it finished</summary>
    [Test]
    public void BatchIsInFlightWhileItIsProcessed()
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string>()).Build();
        var loader = new InternalDataLoader(null, config, null, null, null, null, null, null, null);
        var during = false;

        loader.ProcessInFlight(() => during = loader.IsProcessingNewAuctions());

        Assert.That(during, Is.True);
        Assert.That(loader.IsProcessingNewAuctions(), Is.False);
        Assert.Throws<InvalidOperationException>(() => loader.ProcessInFlight(() => throw new InvalidOperationException()));
        Assert.That(loader.IsProcessingNewAuctions(), Is.False, "a failed batch is not in flight any more");
    }

    [Test]
    public void AiCandidateRaisesFoundPartialFlipWithoutPublishingToKafka()
    {
        var finder = new RecordingAiFinder();
        using var loader = Loader(finder);
        var produced = new List<LowPricedAuction>();
        var observed = new List<LowPricedAuction>();
        loader.FoundPartialFlip += observed.Add;
        loader.StartAiFinder(produced.Add);
        var flip = new LowPricedAuction { Finder = LowPricedAuction.FinderType.AI };

        finder.OnCandidate(flip);

        observed.Should().Equal(flip);
        produced.Should().BeEmpty();

        finder.Publish(flip);

        produced.Should().Equal(flip);
        observed.Should().Equal(flip);
    }

    /// <summary>Each tag's replay scope ends with its own replay, also when that replay failed, and the next tag still replays</summary>
    [Test]
    public async Task AiHistoryReplayEndsEachTagsScopeAfterItsReplay()
    {
        var finder = new RecordingAiFinder("HYPERION", "TERMINATOR") { FailingTag = "HYPERION" };
        using var scopes = new AiReplayScopes(finder);

        await Loader(finder).ReplayAiHistory(scopes, CancellationToken.None);

        finder.Calls.Should().Equal("begin HYPERION", "begin TERMINATOR", "replay HYPERION", "end HYPERION", "replay TERMINATOR", "end TERMINATOR");
    }

    [Test]
    public async Task CancelledAiHistoryReplayStillEndsEveryScope()
    {
        var finder = new RecordingAiFinder("HYPERION", "TERMINATOR");
        using var cancelled = new CancellationTokenSource();
        cancelled.Cancel();

        using (var scopes = new AiReplayScopes(finder))
            await FluentActions.Awaiting(() => Loader(finder).ReplayAiHistory(scopes, cancelled.Token)).Should().ThrowAsync<OperationCanceledException>();

        finder.Calls.Where(c => c.StartsWith("end")).Should().BeEquivalentTo("end HYPERION", "end TERMINATOR");
        finder.Calls.Should().NotContain("replay TERMINATOR");
    }

    [Test]
    public void ScopesOpenedBeforeAFailedOneAreEnded()
    {
        var finder = new RecordingAiFinder("HYPERION", "TERMINATOR") { FailingTag = "TERMINATOR", FailToBegin = true };

        Assert.Throws<InvalidOperationException>(() => new AiReplayScopes(finder));

        finder.Calls.Should().Equal("begin HYPERION", "end HYPERION");
    }

    /// <summary>A sale without a start counts as slow in the AI finder, so an unmarked snipe would train it as a fair price</summary>
    [TestCase(3, false, true, false)]
    [TestCase(3, true, true, false)]
    [TestCase(2, false, false, false)]
    [TestCase(2, true, true, true)]
    [TestCase(0, true, true, true)]
    [TestCase(-1, true, false, false)]
    public void QuickSalesReachTheAiFinderMarkedAsQuickOnceTheHistoryIsLoaded(short listingTime, bool historyLoaded, bool expected, bool marked)
    {
        var sale = new SaveAuction { End = DateTime.UtcNow };

        InternalDataLoader.PreparedForAiFinder(sale, listingTime, historyLoaded).Should().Be(expected);

        sale.Start.Should().Be(marked ? sale.End : default);
    }

    private static InternalDataLoader Loader(IAiFinder finder)
    {
        var config = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string>()).Build();
        return new InternalDataLoader(null, config, null, NullLogger<InternalDataLoader>.Instance, null, null, null, null, finder);
    }
}

/// <summary>An AI finder that records replay scopes and history replays in order and estimates a fixed value</summary>
internal sealed class RecordingAiFinder(params string[] tags) : IAiFinder
{
    public List<string> Calls { get; } = new();
    public string FailingTag { get; init; }
    public bool FailToBegin { get; init; }
    public AiEstimate Estimated { get; set; }
    public Action<LowPricedAuction> Publish { get; private set; }
    public Action<LowPricedAuction> OnCandidate { get; private set; }
    public string Variant => "recording";
    public bool Active => true;
    public IEnumerable<string> ModelTags => tags;
    public IReadOnlyList<string> ActiveTags => tags;

    public IDisposable BeginReplay(string tag)
    {
        if (tag == FailingTag && FailToBegin)
            throw new InvalidOperationException("scope failed");
        Calls.Add("begin " + tag);
        return new Scope(() => Calls.Add("end " + tag));
    }

    public Task ReplayHistory(string tag, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Calls.Add("replay " + tag);
        if (tag == FailingTag)
            throw new InvalidOperationException("replay failed");
        return Task.CompletedTask;
    }

    public Task<AiEstimate> Estimate(SaveAuction auction) => Task.FromResult(Estimated);

    public void Start(Action<LowPricedAuction> publish, Func<bool> pause = null, Action<LowPricedAuction> onCandidate = null)
    {
        Publish = publish;
        OnCandidate = onCandidate;
    }

    public Task AddSale(SaveAuction auction) => Task.CompletedTask;
    public Task Retrain(string tag, CancellationToken cancellationToken, DateTime totalStart, Func<SaveAuction, Task> addSale) => Task.CompletedTask;
    public Task TrainFromTracker(IEnumerable<FlipTracker.Client.Model.ComplicatedFlip> flips) => Task.CompletedTask;
    public IEnumerable<object> GetModelStats() => [];
    public Task PersistModel(string tag) => Task.CompletedTask;

    private sealed class Scope(Action ended) : IDisposable
    {
        private int disposed;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref disposed, 1) == 0)
                ended();
        }
    }
}
