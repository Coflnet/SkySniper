using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using Coflnet.Sky.Core;
using Coflnet.Sky.Sniper.Models;
using Microsoft.Extensions.Logging.Abstractions;
using NUnit.Framework;

namespace Coflnet.Sky.Sniper.Services
{
    public class ActiveUpdaterTests
    {
        /// <summary>
        /// A listing newer than every queued summary (here: its half of the newest split summary has not arrived) must stay
        /// in the lowest bins. Fixture: the clean LEGENDARY Caged Wisp market around issue 395, identifiers stripped.
        /// </summary>
        [Test]
        public async Task KeepsListingNewerThanQueuedSumaries()
        {
            var sniper = new SniperService(null, null, NullLogger<SniperService>.Instance, new CraftCostService(null, null));
            var updater = new ActiveUpdater(sniper, new ActivitySource("test"));
            var now = DateTime.UtcNow;
            var found = new List<LowPricedAuction>();
            sniper.FoundSnipe += found.Add;
            // the 87 clean completed sales of the 33 hours before the reported snipe: (price, minutes before it was listed)
            var sales = new (long price, int minutesAgo)[] {
                (63500000, 1960), (53333333, 1837), (56000000, 1826), (57000000, 1822), (59999999, 1820),
                (59800000, 1819), (60000000, 1813), (64000000, 1786), (65000000, 1784), (66500000, 1782),
                (58000000, 1682), (59000000, 1620), (58999000, 1610), (59000000, 1610), (59000000, 1610),
                (60500000, 1609), (60900000, 1609), (61000000, 1609), (61000000, 1609), (57999999, 1559),
                (57950000, 1545), (55999999, 1522), (56000000, 1518), (57999999, 1504), (57990000, 1485),
                (57999999, 1484), (57000000, 1473), (60900000, 1456), (59000000, 1348), (58999999, 1275),
                (59000000, 1268), (59990000, 1268), (60000000, 1268), (61000000, 1268), (61000000, 1268),
                (61900000, 1268), (62000000, 1267), (63000000, 1260), (64000000, 1217), (64999990, 1171),
                (60000000, 1091), (62000000, 1089), (62700000, 1043), (64800000, 1033), (64900000, 1015),
                (65999999, 1005), (66889998, 987), (66555548, 939), (66889999, 939), (66890000, 939), (66900000,
                939), (66676767, 894), (61999999, 807), (62684999, 804), (63000000, 785), (66000000, 778),
                (66900000, 776), (66999998, 691), (67000000, 691), (67338382, 691), (67676767, 689), (65999999,
                685), (63000000, 532), (64000000, 439), (63333333, 435), (57900000, 364), (58000000, 362),
                (58500000, 362), (59000000, 352), (57575757, 347), (59500000, 330), (60000000, 326), (63000000,
                323), (58500000, 248), (58999999, 231), (58000000, 214), (58000000, 191), (58999999, 175),
                (58000000, 154), (59000000, 152), (59000000, 144), (59999999, 142), (64000000, 121), (65000000,
                110), (59000000, 89), (63990000, 89), (60000000, 6) };
            for (int i = 0; i < sales.Length; i++)
            {
                var sale = Listing(100 + i, sales[i].price, now.AddMinutes(-sales[i].minutesAgo - 20));
                sale.HighestBidAmount = sale.StartingBid;
                sale.End = now.AddMinutes(-sales[i].minutesAgo);
                sale.Bids = new() { new SaveBids() { Bidder = (0x5000 + i).ToString("x4"), Amount = sale.StartingBid, Timestamp = sale.End } };
                sniper.AddSoldItem(sale);
            }
            sniper.State = SniperState.FullyLoaded;
            var olderListing = Listing(1, 67_000_000, now.AddDays(-4));
            var goneListing = Listing(2, 61_000_000, now.AddMinutes(-20));
            var newListing = Listing(3, 60_000_000, now.AddMinutes(-2));
            foreach (var listing in new[] { olderListing, goneListing, newListing })
                sniper.TestNewAuction(listing, false);
            sniper.ProcessLbins();

            // three earlier updates that were taken before the new listing existed, and the first half of the newest
            // update; the half holding the new listing has not been consumed yet
            var oldest = now.AddMinutes(-3).AddSeconds(1);
            await updater.ProcessSumary(Sumary(oldest, olderListing));
            await updater.ProcessSumary(Sumary(now.AddMinutes(-2.5), olderListing));
            await updater.ProcessSumary(Sumary(now.AddMinutes(-2.2), olderListing));
            await Task.Delay(TimeSpan.FromSeconds(1.5)); // the oldest summary is now three minutes old
            await updater.ProcessSumary(Sumary(now.AddSeconds(-10), olderListing, part: 1));

            var bucket = sniper.Lookups["CAGED_WISP"].Lookup.Values.Single(b => b.Lbins.Count > 0);
            Assert.That(bucket.Lbins.Select(l => l.Price), Is.EqualTo(new long[] { 60_000_000, 67_000_000 }));

            // the snipe auction of issue 395 (clean, BIN, no bids yet): with the 60m listing as lowest bin it is no snipe
            sniper.TestNewAuction(Listing(4, 59_990_000, DateTime.UtcNow));
            Assert.That(found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER), Is.Empty);
        }

        private static SaveAuction Listing(long uid, long price, DateTime start)
        {
            return new SaveAuction()
            {
                Tag = "CAGED_WISP",
                ItemName = "Caged Wisp",
                Tier = Tier.LEGENDARY,
                Bin = true,
                Count = 1,
                StartingBid = price,
                Enchantments = new(),
                FlatenedNBT = new(),
                UId = uid,
                AuctioneerId = (0x1000 + uid).ToString("x4"),
                Start = start,
                End = start.AddDays(14)
            };
        }

        private static AhStateSumary Sumary(DateTime time, SaveAuction active, int part = 0)
        {
            return new AhStateSumary()
            {
                Time = time,
                Part = part,
                PartCount = part == 0 ? 0 : 2,
                ActiveAuctions = new ConcurrentDictionary<long, long>(new Dictionary<long, long> { { active.UId, active.End.Ticks } })
            };
        }
    }
}
