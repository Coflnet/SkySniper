using System;
using System.Collections.Generic;
using System.Linq;
using Coflnet.Sky.Sniper.Models;
using Microsoft.Extensions.Logging.Abstractions;
using NUnit.Framework;

namespace Coflnet.Sky.Sniper.Services;

/// <summary>
/// The 25th percentile rule in UpdateMedian targets new fire sale items whose sales are all from today.
/// High volume items (e.g. WATER_HYDRA_HEAD, ~1,300 sales/day) fill the 80 reference bucket within an hour,
/// so their bucket also holds only sales from today; the rule must not apply to them.
/// </summary>
public class FireSalePercentileTests
{
    private const int FullBucketSize = 80; // SniperService.SizeToKeep
    private const long LowSnipe = 209_999;
    private const long SecondLowSnipe = 220_000;

    private SniperService service = null!;
    private long idCounter;

    [SetUp]
    public void Setup()
    {
        // anchor the epoch to the wall clock so GetDay() is stable no matter when the test runs
        SniperService.StartTime = DateTime.UtcNow.Date.AddDays(-45);
        service = new SniperService(null, null, NullLogger<SniperService>.Instance, null);
        idCounter = 1;
    }

    [Test]
    public void FullBucketOfTodayIsNotPricedAtTheLowSnipes()
    {
        var bucket = HighVolumeBucketWithSnipes();
        var deduplicated = SniperService.ApplyAntiMarketManipulation(bucket);
        Assert.That(deduplicated.Count, Is.InRange(10, 12), "precondition: buyer dedup leaves ~11 references");
        Assert.That(deduplicated.Select(d => d.Price), Does.Contain(LowSnipe).And.Contain(SecondLowSnipe));

        service.UpdateMedian(bucket);

        Assert.That(SniperService.IsFireSaleBucket(bucket, SniperService.GetDay()), Is.False);
        Assert.That(bucket.Price, Is.GreaterThanOrEqualTo(500_000), "the 25th percentile of the deduplicated references is a snipe");
    }

    [Test]
    public void ThinBucketOfTodayStillUsesTwentyFifthPercentile()
    {
        var bucket = new ReferenceAuctions();
        var today = SniperService.GetDay();
        long[] prices = [5_000_000, 4_800_000, 4_600_000, 4_400_000, 4_200_000, 4_000_000, 3_800_000, 3_600_000, 3_400_000, 3_200_000];
        for (short i = 0; i < prices.Length; i++)
            bucket.EnqueueReference(Reference(today, prices[i], seller: (short)(100 + i), buyer: (short)(1 + i)));

        service.UpdateMedian(bucket);

        Assert.That(SniperService.IsFireSaleBucket(bucket, today), Is.True);
        // 25th percentile of 10 references: the 2nd lowest price
        Assert.That(bucket.Price, Is.EqualTo(3_400_000));
    }

    [Test]
    public void BucketWithOlderReferenceIsNoFireSale()
    {
        var bucket = new ReferenceAuctions();
        var today = SniperService.GetDay();
        bucket.EnqueueReference(Reference((short)(today - 1), 1_000_000, seller: 100, buyer: 1));
        for (short i = 1; i < 10; i++)
            bucket.EnqueueReference(Reference(today, 1_000_000, seller: (short)(100 + i), buyer: (short)(1 + i)));

        Assert.That(SniperService.IsFireSaleBucket(bucket, today), Is.False);
    }

    /// <summary>
    /// 80 sales from today: 78 priced 500k-1M bought by 9 repeat buyers plus two snipes by distinct buyers,
    /// so buyer dedup keeps 11 references of which two are the snipes.
    /// </summary>
    private ReferenceAuctions HighVolumeBucketWithSnipes()
    {
        var bucket = new ReferenceAuctions();
        var today = SniperService.GetDay();
        var random = new Random(7);
        var normal = new Queue<long>(Enumerable.Range(0, FullBucketSize - 2).Select(_ => (long)random.Next(500, 1000) * 1_000));
        for (short i = 0; i < FullBucketSize; i++)
        {
            var seller = (short)(100 + i);
            var reference = i switch
            {
                30 => Reference(today, LowSnipe, seller, buyer: 20),
                50 => Reference(today, SecondLowSnipe, seller, buyer: 21),
                _ => Reference(today, normal.Dequeue(), seller, buyer: (short)(1 + i % 9))
            };
            bucket.EnqueueReference(reference);
        }
        return bucket;
    }

    private ReferencePrice Reference(short day, long price, short seller, short buyer) => new()
    {
        AuctionId = idCounter++,
        Day = day,
        Price = price,
        Seller = seller,
        Buyer = buyer
    };
}
