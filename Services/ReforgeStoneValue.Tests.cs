using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using AwesomeAssertions;
using Coflnet.Sky.Core;
using Coflnet.Sky.Core.Services;
using Coflnet.Sky.Sniper.Models;
using Microsoft.Extensions.Logging.Abstractions;
using NUnit.Framework;

namespace Coflnet.Sky.Sniper.Services;

/// <summary>
/// Regression tests for reforges that need an expensive reforge stone (production 2026-12-15: Submerged
/// MAGMA_LORD_BOOTS priced at 17,480,400, close to the 16.1m clean price, although its references had a ~26m median
/// and the Deep Sea Orb alone costs ~13.7m). The price was the craft cost cap for keys without enchants and modifiers
/// (craft cost × 1.08 + 750k), which ignored the reforge of the key.
/// </summary>
public class ReforgeStoneValueTests
{
    private const string Boots = "MAGMA_LORD_BOOTS";
    // craft cost × 1.08 + 750k = 17,480,400, the production price of the submerged bucket
    private const double BootsCraftCost = 15_491_111.12;
    private const long CraftCap = 17_480_400;
    private SniperService service;
    private MockCraftCostService craftCosts;

    private class MockCraftCostService : ICraftCostService
    {
        public Dictionary<string, double> Costs { get; } = new();
        public ConcurrentDictionary<string, Category> ItemCategories { get; set; } = new();
        public void AddCostForSpecialItems() { }
        public bool TryGetCost(string itemId, out double cost) => Costs.TryGetValue(itemId, out cost);
    }

    [SetUp]
    public void Setup()
    {
        SniperService.MIN_TARGET = 0;
        SniperService.StartTime = DateTime.UtcNow.Date.AddDays(-45);
        craftCosts = new MockCraftCostService();
        service = new SniperService(new HypixelItemService(null, NullLogger<HypixelItemService>.Instance), null,
            NullLogger<SniperService>.Instance, craftCosts);
    }

    [TearDown]
    public void TearDown() => SniperService.MIN_TARGET = 200_000;

    [Test]
    public void SubmergedBucketIncludesPricedStone()
    {
        SeedItemPrice("DEEP_SEA_ORB", 13_695_188);
        AddCleanSales();
        AddSubmergedSales();

        UpdateAllMedians();

        SubmergedBucket().Price.Should().BeInRange(23_000_000, 27_000_000,
            "the submerged references have a ~26m median and the stone alone costs ~13.7m");
    }

    [Test]
    public void CraftCostCapIncludesReforgeValue()
    {
        craftCosts.Costs[Boots] = BootsCraftCost;
        SeedItemPrice("DEEP_SEA_ORB", 13_695_188);
        AddCleanSales();
        AddSubmergedSales();

        UpdateAllMedians();

        SubmergedBucket().Price.Should().BeInRange(23_000_000, 27_000_000,
            "the craft cost is for the unreforged item, the stone and apply cost come on top");
    }

    [Test]
    public void CraftCostCapStillLimitsUnreforgedKey()
    {
        craftCosts.Costs[Boots] = BootsCraftCost;
        for (int i = 0; i < 30; i++)
            service.AddSoldItem(Auction(100 + i, 15 + i, ItemReferences.Reforge.None, 20_000_000 + i % 7 * 400_000));

        UpdateAllMedians();

        CleanBucket().Price.Should().Be(CraftCap);
    }

    [Test]
    public void CraftCostCapAddsOnlyApplyCostForUnpricedStone()
    {
        craftCosts.Costs[Boots] = BootsCraftCost;
        AddCleanSales();
        AddSubmergedSales();

        UpdateAllMedians();

        SubmergedBucket().Price.Should().Be(CraftCap + 750_000 * 11 / 10);
    }

    [Test]
    public void ColdStartWithoutStonePriceDoesNotPinLowReforgeValue()
    {
        // startup: the history load prices buckets before the bazaar consumer priced the stone
        AddCleanSales();
        AddSubmergedSales();
        UpdateAllMedians();
        SubmergedBucket().Price.Should().BeLessThan(20_000_000, "without a stone price only the apply cost is known");

        SeedItemPrice("DEEP_SEA_ORB", 13_695_188);
        service.AddSoldItem(Auction(900, 45, ItemReferences.Reforge.submerged, 26_000_000));

        SubmergedBucket().Price.Should().BeInRange(23_000_000, 27_000_000,
            "the reforge value computed while the stone was unpriced must not be reused once it is priced");
    }

    [Test]
    public void UnpricedStoneKeepsApplyCostCap()
    {
        AddCleanSales();
        AddSubmergedSales();

        UpdateAllMedians();

        var clean = service.Lookups[Boots].CleanPricePerTier[Tier.LEGENDARY];
        SubmergedBucket().Price.Should().Be(clean + 750_000 * 11 / 10,
            "an unpriced stone leaves only the apply cost to cap the reforge bucket at, as before");
    }

    private void AddCleanSales()
    {
        for (int i = 0; i < 30; i++)
            service.AddSoldItem(Auction(100 + i, 15 + i, ItemReferences.Reforge.None, 16_000_000 + i % 7 * 400_000));
    }

    private void AddSubmergedSales()
    {
        for (int i = 0; i < 24; i++)
            service.AddSoldItem(Auction(500 + i, 21 + i, ItemReferences.Reforge.submerged, 21_000_000 + i * 7 % 11 * 1_000_000));
    }

    private ReferenceAuctions SubmergedBucket()
        => service.Lookups[Boots].Lookup.Single(l => l.Key.Reforge == ItemReferences.Reforge.submerged).Value;

    private ReferenceAuctions CleanBucket()
        => service.Lookups[Boots].Lookup.Single(l => l.Key.Reforge == ItemReferences.Reforge.Any).Value;

    private static SaveAuction Auction(long uid, int day, ItemReferences.Reforge reforge, long price) => new()
    {
        Tag = Boots,
        Tier = Tier.LEGENDARY,
        Reforge = reforge,
        Count = 1,
        UId = uid,
        StartingBid = price,
        HighestBidAmount = price,
        End = SniperService.StartTime.AddDays(day),
        AuctioneerId = (0x1000 + uid).ToString("x4") + "00000000000000000000000000",
        Category = Category.ARMOR,
        Enchantments = new List<Enchantment>(),
        FlatenedNBT = new Dictionary<string, string>(),
    };

    private void SeedItemPrice(string tag, long price)
    {
        var key = new AuctionKey
        {
            Enchants = new(new List<Models.Enchant>()),
            Reforge = ItemReferences.Reforge.None,
            Modifiers = new(new List<KeyValuePair<string, string>>()),
            Tier = Tier.UNKNOWN,
            Count = 0
        };
        service.Lookups[tag] = new PriceLookup
        {
            Lookup = new(new Dictionary<AuctionKey, ReferenceAuctions> { { key, new ReferenceAuctions { Price = price } } })
        };
    }

    private void UpdateAllMedians()
    {
        foreach (var lookup in service.Lookups.Where(l => l.Key == Boots))
            foreach (var item in lookup.Value.Lookup)
                service.UpdateMedian(item.Value, (lookup.Key, service.GetBreakdownKey(item.Key, lookup.Key)));
    }
}
