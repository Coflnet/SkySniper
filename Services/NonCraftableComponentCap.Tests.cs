using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using AwesomeAssertions;
using Coflnet.Sky.Core;
using Coflnet.Sky.Core.Services;
using Coflnet.Sky.Sniper.Models;
using Microsoft.Extensions.Logging.Abstractions;
using Newtonsoft.Json;
using NUnit.Framework;

namespace Coflnet.Sky.Sniper.Services;

/// <summary>
/// A key holding a component that can not be bought and applied to a clean item (an enchant that only levels up
/// through use, or an enchant without a book price) is not bounded by the sum of its component prices. When the
/// bucket's own references sell clearly above that sum, the bucket is capped at their lower quartile instead.
/// Each fixture holds a completed BIN auction as listed, the bucket references that existed before its listing day,
/// the bazaar prices of its enchant books and the price the same item sold for afterwards.
/// </summary>
public class NonCraftableComponentCapTests
{
    [TearDown]
    public void TearDown()
    {
        SniperService.MIN_TARGET = 200_000;
        SniperService.StartTime = new DateTime(2021, 9, 25);
    }

    [TestCase("HelixChopperAbsorb9.json", 117_355_291)]
    [TestCase("HelixChopperAbsorb8.json", 55_311_327)]
    [TestCase("HelixHelmetForestPledgeA.json", 28_011_452)]
    [TestCase("HelixHelmetForestPledgeB.json", 28_040_359)]
    [TestCase("HelixHelmetForestPledgeScuba.json", 21_000_000)]
    [TestCase("PetSkeletonExpA.json", 11_449_344)]
    [TestCase("PetSkeletonExpB.json", 12_060_647)]
    [TestCase("DivanBootsDeepMarket.json", 32_099_999)]
    [TestCase("TitaniumRelicDeepMarket.json", 44_500_000)]
    [TestCase("TitaniumDrillDeepMarket.json", 36_628_995)]
    [TestCase("NewYearCakeYear21.json", 40_000_000)]
    [TestCase("NewYearCakeYear7.json", 58_106_746)]
    public void FindsListingBelowReferencesWithoutExceedingLaterSale(string fixtureName, long expectedTarget)
    {
        var fixture = Fixture.Load(fixtureName);
        var service = CreateService(fixture);
        var found = new List<LowPricedAuction>();
        service.FoundSnipe += found.Add;

        service.TestNewAuction(fixture.Auction);

        var best = found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN || f.Finder == LowPricedAuction.FinderType.SNIPER)
            .OrderByDescending(f => f.TargetPrice).FirstOrDefault();
        best.Should().NotBeNull("the listing is far below what the same items sold for");
        best.TargetPrice.Should().BeGreaterThan(fixture.Auction.StartingBid);
        best.TargetPrice.Should().BeLessThanOrEqualTo(fixture.LaterSalePrice, "the target must not exceed what the item sold for afterwards");
        best.TargetPrice.Should().BeInRange(expectedTarget * 99 / 100, expectedTarget * 101 / 100, "the target is pinned to its current value so a later change of the valuation shows up");
    }

    [Test]
    public void UsageLeveledEnchantAboveLevelOneCountsAsNonCraftable()
    {
        SniperService.HasNonCraftableComponent(Breakdown(new Enchant { Type = Enchantment.EnchantmentType.absorb, Lvl = 9 })).Should().BeTrue();
        SniperService.HasNonCraftableComponent(Breakdown(new Enchant { Type = Enchantment.EnchantmentType.absorb, Lvl = 1 })).Should().BeFalse("the level 1 book can be bought");
        SniperService.HasNonCraftableComponent(Breakdown(new Enchant { Type = Enchantment.EnchantmentType.sharpness, Lvl = 6 })).Should().BeFalse();
    }

    [Test]
    public void EnchantWithoutBookPriceCountsAsNonCraftable()
    {
        var enchant = new Enchant { Type = Enchantment.EnchantmentType.forest_pledge, Lvl = 6 };
        var key = Breakdown(enchant);
        key.ValueBreakdown.Add(new SniperService.RankElem(enchant, -1));
        SniperService.HasNonCraftableComponent(key).Should().BeTrue();
    }

    [Test]
    public void NegativeModifierEstimateDoesNotCountAsNonCraftable()
    {
        var key = Breakdown(new Enchant { Type = Enchantment.EnchantmentType.sharpness, Lvl = 6 });
        key.ValueBreakdown.Add(new SniperService.RankElem(new KeyValuePair<string, string>("baseStatBoost", "30"), -8_000_000) { IsEstimate = true });
        SniperService.HasNonCraftableComponent(key).Should().BeFalse("a below average stat roll lowers the value, its price is known");
    }

    [Test]
    public void PricedComponentsKeepCraftCostCap()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable(("ENCHANTMENT_SHARPNESS_6", 1_000_000)) });
        var bucket = AddBucket(service, "CRAFTABLE_SWORD", Key(Tier.EPIC, Enchantment.EnchantmentType.sharpness, 6),
            BucketWithReferences(1000, 50_000_000, 52_000_000, 54_000_000, 56_000_000, 58_000_000, 60_000_000));

        service.RefreshLookup("CRAFTABLE_SWORD");

        bucket.Price.Should().BeLessThan(10_000_000, "a clean item plus one bought book costs about 6M");
    }

    [Test]
    public void LowLevelUsageEnchantOnPricedKeyKeepsCraftCostCap()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable(("ENCHANTMENT_CULTIVATING_1", 1_000_000), ("ENCHANTMENT_HARVESTING_6", 1_000_000)) });
        var key = new AuctionKey(new List<Enchant>
        {
            new() { Type = Enchantment.EnchantmentType.cultivating, Lvl = 6 },
            new() { Type = Enchantment.EnchantmentType.harvesting, Lvl = 6 }
        }, ItemReferences.Reforge.Any, new List<KeyValuePair<string, string>>(), Tier.EPIC, 1);
        var bucket = AddBucket(service, "USAGE_HOE", key,
            BucketWithReferences(1000, 17_000_000, 17_500_000, 18_000_000, 19_000_000, 20_000_000, 21_000_000, 22_000_000, 23_000_000));

        service.RefreshLookup("USAGE_HOE");

        bucket.Price.Should().BeLessThan(16_500_000, "the references do not sell clearly above the component sum, so it stays the cap");
    }

    [Test]
    public void UnpricedEnchantIsCappedAtLowerQuartileOfReferences()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable(("RECOMBOBULATOR_3000", 8_000_000)) });
        var bucket = AddUnpricedHelmet(service);

        service.RefreshLookup("UNPRICED_HELMET");

        bucket.Price.Should().Be(22_000_000, "the lower quartile of the eight references, above the 14M component sum");
    }

    /// <summary>
    /// The floor a dungeon drop comes from can not be added to another item, so its fixed value is only an estimate.
    /// </summary>
    [Test]
    public void DungeonFloorDropIsCappedAtLowerQuartileOfReferences()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable() });
        var key = new AuctionKey(new(), ItemReferences.Reforge.Any,
            new List<KeyValuePair<string, string>> { new("baseStatBoost", "50"), new("item_tier", "10") }, Tier.LEGENDARY, 1);
        var bucket = AddBucket(service, "SKELETON_MASTER_CHESTPLATE", key,
            BucketWithReferences(1000, 99_000_000, 100_000_000, 105_000_000, 110_000_000, 112_000_000, 115_000_000, 118_000_000, 120_000_000));

        service.RefreshLookup("SKELETON_MASTER_CHESTPLATE");

        bucket.Price.Should().Be(100_000_000, "the lower quartile of the eight references, above the 39M component sum");
    }

    [Test]
    public void PartialBazaarKeepsCraftCostCap()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = new() { ["RECOMBOBULATOR_3000"] = 8_000_000 } });
        var bucket = AddUnpricedHelmet(service);

        service.RefreshLookup("UNPRICED_HELMET");

        bucket.Price.Should().Be(13_799_998, "without enchant book prices a missing book price says nothing");
    }

    /// <summary>
    /// Without any bazaar price no component has a value and the craft cost cap does not apply, as before.
    /// </summary>
    [Test]
    public void EmptyBazaarKeepsOldPrice()
    {
        var service = CreateService(new Fixture { Day = 1000 });
        var bucket = AddUnpricedHelmet(service);

        service.RefreshLookup("UNPRICED_HELMET");

        bucket.Price.Should().Be(EmptyBazaarHelmetPrice);
    }

    [Test]
    public void QuartileAboveInputKeepsInput()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable(("RECOMBOBULATOR_3000", 8_000_000)) });
        AddUnpricedHelmet(service);
        var key = service.GetBreakdownKey(UnpricedHelmetKey, "UNPRICED_HELMET");
        var references = BucketWithReferences(1000, 40_000_000, 41_000_000, 42_000_000, 43_000_000).References.ToList();

        var price = service.CapAtCraftCostOrReferences("UNPRICED_HELMET", key, 25_000_000, 0, references, out var raised);

        price.Should().Be(25_000_000);
        raised.Should().BeTrue();
    }

    /// <summary>
    /// 54 sales around 35M during the last week, then 6 at 25M today and a 26M listing: the craft cost (about 17M)
    /// is raised to the price before the cap (25M), and the steps after the cap must not lift it any further.
    /// </summary>
    [Test]
    public void RaisedCapIsNotLiftedFurtherByRecentSales()
    {
        const short today = 998;
        var service = CreateService(new Fixture { Day = today, Bazaar = WithBookTable(("ENCHANTMENT_ABSORB_1", 4_000_000), ("RECOMBOBULATOR_3000", 8_000_000)) });
        var bucket = new ReferenceAuctions();
        for (int i = 0; i < 60; i++)
        {
            var isToday = i >= 54;
            bucket.EnqueueReference(new ReferencePrice
            {
                AuctionId = i + 1,
                Price = (isToday ? 25_000_000 : 35_000_000) + i,
                Day = (short)(isToday ? today : 991 + i / 8),
                Seller = (short)(i + 1)
            });
        }
        bucket.Lbins.Add(new ReferencePrice { AuctionId = 1_000, Price = 26_000_000, Day = today, Seller = 1_000 });
        var key = new AuctionKey(new List<Enchant> { new() { Type = Enchantment.EnchantmentType.absorb, Lvl = 6 } }, ItemReferences.Reforge.Any,
            new List<KeyValuePair<string, string>> { new("rarity_upgrades", "1") }, Tier.LEGENDARY, 1);
        AddBucket(service, "USAGE_AXE", key, bucket, today);

        service.RefreshLookup("USAGE_AXE");

        bucket.Price.Should().BeLessThanOrEqualTo(25_100_000, "the newest sales were at 25M");
        bucket.RiskyEstimate.Should().BeLessThanOrEqualTo(25_100_000);
    }

    [TestCase("0.3")]
    [TestCase("0.6")]
    [TestCase("1")]
    public void LowestPetExperienceGroupsQualify(string group)
    {
        SniperService.HasLowPetExperience("PET_SKELETON", PetBreakdown(group)).Should().BeTrue();
    }

    [TestCase("0")]
    [TestCase("2")]
    [TestCase("3")]
    [TestCase("6")]
    public void OtherPetExperienceGroupsDoNotQualify(string group)
    {
        SniperService.HasLowPetExperience("PET_SKELETON", PetBreakdown(group)).Should().BeFalse();
    }

    [Test]
    public void NonPetWithExperienceModifierDoesNotQualify()
    {
        SniperService.HasLowPetExperience("SOME_SWORD", PetBreakdown("0.3")).Should().BeFalse();
    }

    [Test]
    public void PetWithoutExperienceModifierDoesNotQualify()
    {
        var key = PetBreakdown(Tier.LEGENDARY, new KeyValuePair<string, string>("candyUsed", "0"));
        SniperService.HasLowPetExperience("PET_SKELETON", key).Should().BeFalse();
    }

    /// <summary>The experience groups are on the legendary scale: in these groups a common or uncommon pet is close to its max level</summary>
    [TestCase(Tier.COMMON)]
    [TestCase(Tier.UNCOMMON)]
    public void CommonAndUncommonPetsDoNotQualify(Tier tier)
    {
        var key = PetBreakdown(tier, new("candyUsed", "0"), new("exp", "0.3"));
        SniperService.HasLowPetExperience("PET_SKELETON", key).Should().BeFalse();
    }

    [TestCase(Tier.RARE)]
    [TestCase(Tier.EPIC)]
    [TestCase(Tier.MYTHIC)]
    public void RareAndHigherPetsQualify(Tier tier)
    {
        var key = PetBreakdown(tier, new("candyUsed", "0"), new("exp", "0.6"));
        SniperService.HasLowPetExperience("PET_SKELETON", key).Should().BeTrue();
    }

    /// <summary>On the longer experience scale the same groups are levels around 100, not little experience</summary>
    [Test]
    public void PetWithLongerExperienceScaleDoesNotQualify()
    {
        SniperService.HasLowPetExperience("PET_GOLDEN_DRAGON", PetBreakdown("0.3")).Should().BeFalse();
    }

    /// <summary>Candy gives the experience at once, so the craft cost stays the bound</summary>
    [Test]
    public void PetGivenCandyDoesNotQualify()
    {
        var key = PetBreakdown(Tier.LEGENDARY, new("candyUsed", "1"), new("exp", "0.6"));
        SniperService.HasLowPetExperience("PET_SKELETON", key).Should().BeFalse();
    }

    [Test]
    public void LowExperiencePetIsCappedAtNinetyFivePercentOfLowerQuartile()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable() });
        AddSkeletonPetBuckets(service);
        var key = service.GetBreakdownKey(LowExpPetKey, "PET_SKELETON");

        var price = service.CapAtCraftCostOrReferences("PET_SKELETON", key, 20_000_000, 0, PetReferences(12_000_000, 13_000_000, 14_000_000, 15_000_000), out var raised);

        price.Should().Be(11_400_000, "95 percent of the 12M lower quartile");
        raised.Should().BeTrue();
    }

    [Test]
    public void LowExperiencePetThresholdUsesUnreducedLowerQuartile()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable() });
        AddSkeletonPetBuckets(service);
        var key = service.GetBreakdownKey(LowExpPetKey, "PET_SKELETON");
        var capped = service.CapAtCraftCostOrReferences("PET_SKELETON", key, 20_000_000, 0, PetReferences(1_000_000), out _);
        capped.Should().BeLessThan(20_000_000, "the craft cost caps the price");

        var belowThreshold = service.CapAtCraftCostOrReferences("PET_SKELETON", key, 20_000_000, 0, PetReferences(capped * 124 / 100), out var raisedBelow);
        var aboveThreshold = service.CapAtCraftCostOrReferences("PET_SKELETON", key, 20_000_000, 0, PetReferences(capped * 126 / 100), out var raisedAbove);

        belowThreshold.Should().Be(capped);
        raisedBelow.Should().BeFalse();
        aboveThreshold.Should().BeGreaterThan(capped, "1.26 times the craft cost is above the threshold, and 95 percent of it still above the cap");
        raisedAbove.Should().BeTrue();
    }

    [Test]
    public void LowExperiencePetCapNeverExceedsUncappedPrice()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable() });
        AddSkeletonPetBuckets(service);
        var key = service.GetBreakdownKey(LowExpPetKey, "PET_SKELETON");
        var capped = service.CapAtCraftCostOrReferences("PET_SKELETON", key, 20_000_000, 0, PetReferences(1_000_000), out _);
        var price = capped + 1_000_000;

        var result = service.CapAtCraftCostOrReferences("PET_SKELETON", key, price, 0, PetReferences(capped * 3, capped * 3, capped * 3, capped * 3), out _);

        result.Should().Be(price);
    }

    [Test]
    public void HigherPetExperienceKeepsCraftCostCap()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable() });
        AddSkeletonPetBuckets(service);
        var key = service.GetBreakdownKey(new AuctionKey(new(), ItemReferences.Reforge.Any,
            new List<KeyValuePair<string, string>> { new("exp", "2") }, Tier.LEGENDARY, 1), "PET_SKELETON");
        var capped = service.CapAtCraftCostOrReferences("PET_SKELETON", key, 20_000_000, 0, PetReferences(1_000_000), out _);
        capped.Should().BeLessThan(20_000_000);

        var result = service.CapAtCraftCostOrReferences("PET_SKELETON", key, 20_000_000, 0, PetReferences(19_000_000, 19_000_000, 19_000_000, 19_000_000), out var raised);

        result.Should().Be(capped);
        raised.Should().BeFalse();
    }

    [Test]
    public void ComponentAndPetExperienceBothApplyUsesReducedQuartile()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable(("RECOMBOBULATOR_3000", 8_000_000)) });
        AddSkeletonPetBuckets(service);
        var key = service.GetBreakdownKey(new AuctionKey(new List<Enchant> { new() { Type = Enchantment.EnchantmentType.absorb, Lvl = 9 } },
            ItemReferences.Reforge.Any, new List<KeyValuePair<string, string>> { new("candyUsed", "0"), new("exp", "0.3") }, Tier.LEGENDARY, 1), "PET_SKELETON");
        var references = BucketWithReferences(1000, 40_000_000, 41_000_000, 42_000_000, 43_000_000).References.ToList();

        var price = service.CapAtCraftCostOrReferences("PET_SKELETON", key, 50_000_000, 0, references, out var raised);

        SniperService.HasNonCraftableComponent(key).Should().BeTrue();
        price.Should().Be(38_000_000, "95 percent of the 40M lower quartile");
        raised.Should().BeTrue();
    }

    /// <summary>
    /// Pets with little experience sell for about twice their craft cost estimate. Bucket price must follow the sales.
    /// </summary>
    [Test]
    public void LowExperiencePetBucketFollowsOwnSalesInsteadOfCraftCost()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable() });
        var bucket = AddSkeletonPetBuckets(service);

        service.RefreshLookup("PET_SKELETON");

        bucket.Price.Should().BeInRange(12_000_000, 12_800_000, "about 95 percent of the 13.4M lower quartile instead of the 6.9M craft cost");
        bucket.Price.Should().BeGreaterThan(9_000_000 * 130 / 100, "a pet listed at 9M is recognisably underpriced");
    }

    /// <summary>
    /// Forged mining items (drills, Divan armor, relics) sold dozens of times a day for 1.4 to 2 times the craft
    /// cost of their recipe, so the clean bucket was capped far below every sale and no listing was reported.
    /// </summary>
    [Test]
    public void DeepCleanMarketIsCappedAtLowerQuartileInsteadOfCraftCost()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable(), CraftCosts = { [ForgedItem] = 20_000_000 } });
        var bucket = AddBucket(service, ForgedItem, CleanKey, BucketFromSellers(1000, sellers: 20, references: 20, 35_000_000, 39_000_000));

        service.RefreshLookup(ForgedItem);

        bucket.Price.Should().BeInRange(35_000_000, 36_000_000, "the lower quartile of 20 sales between 35M and 39M, far above the 22.35M craft cost cap");
    }

    [Test]
    public void ThinCleanMarketKeepsCraftCostCap()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable(), CraftCosts = { [ForgedItem] = 20_000_000 } });
        var bucket = AddBucket(service, ForgedItem, CleanKey, BucketFromSellers(1000, sellers: 14, references: 14, 35_000_000, 39_000_000));

        service.RefreshLookup(ForgedItem);

        bucket.Price.Should().Be(CraftCostCap, "14 sales are too few to disprove the craft cost");
    }

    [Test]
    public void OldCleanMarketKeepsCraftCostCap()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable(), CraftCosts = { [ForgedItem] = 20_000_000 } });
        var bucket = AddBucket(service, ForgedItem, CleanKey, BucketFromSellers(990, sellers: 40, references: 40, 35_000_000, 39_000_000));

        service.RefreshLookup(ForgedItem);

        bucket.Price.Should().Be(CraftCostCap, "sales from more than a week ago do not show the current market");
    }

    [Test]
    public void FewSellersCanNotLiftCleanCraftCostCap()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable(), CraftCosts = { [ForgedItem] = 20_000_000 } });
        var bucket = AddBucket(service, ForgedItem, CleanKey, BucketFromSellers(1000, sellers: 6, references: 40, 35_000_000, 39_000_000));

        service.RefreshLookup(ForgedItem);

        bucket.Price.Should().Be(CraftCostCap, "40 sales from 6 sellers count as 6 after the anti manipulation filter");
    }

    [Test]
    public void OnlyKeysCappedAtStackCraftCostQualifyForDeepMarketRaise()
    {
        var service = CreateService(new Fixture { Day = 1000, Bazaar = WithBookTable(), CraftCosts = { [ForgedItem] = 20_000_000 } });
        var lookup = service.Lookups.GetOrAdd(ForgedItem, _ => new PriceLookup());

        service.GetCraftCapRaise(ForgedItem, CleanBreakdown()).Should().Be(SniperService.CraftCapRaise.DeepCleanMarket);
        service.GetCraftCapRaise(ForgedItem, CleanBreakdown(new KeyValuePair<string, string>("rarity_upgrades", "1"))).Should().Be(SniperService.CraftCapRaise.None);
        service.GetCraftCapRaise("UNCRAFTABLE_ITEM", CleanBreakdown()).Should().Be(SniperService.CraftCapRaise.None, "no craft cost, no stack craft cost cap");
        lookup.HasMultipleRarities = true;
        service.GetCraftCapRaise(ForgedItem, CleanBreakdown()).Should().Be(SniperService.CraftCapRaise.None,
            "items with several rarities are capped at clean price plus reforge, which the market depth must not lift");
    }

    [Test]
    public void DeepMarketCountsOnlyTheLastSevenDays()
    {
        var references = SpreadOverDays(today: 1000, days: 1, perDay: 14, 35_000_000, 39_000_000);
        references.Add(Reference(100, 36_000_000, day: 994, buyer: 2_000));

        SniperService.DeepMarketReferenceCap(references, 20_000_000, 1000).Should().BeGreaterThan(0, "day 994 is the seventh day back from day 1000");
        references[^1] = Reference(100, 36_000_000, day: 993, buyer: 2_000);
        SniperService.DeepMarketReferenceCap(references, 20_000_000, 1000).Should().Be(0, "day 993 is eight days back, leaving 14 references");
    }

    [Test]
    public void DeepMarketIgnoresSalesWithoutKnownBuyer()
    {
        var references = SpreadOverDays(today: 1000, days: 1, perDay: 14, 35_000_000, 39_000_000);
        references.Add(Reference(100, 36_000_000, day: 1000, buyer: 0));

        SniperService.DeepMarketReferenceCap(references, 20_000_000, 1000).Should().Be(0, "a sale without a known buyer can not be checked for wash trading");
    }

    [Test]
    public void DeepMarketLowerQuartileIgnoresOlderSales()
    {
        var references = SpreadOverDays(today: 1000, days: 7, perDay: 3, 35_000_000, 39_000_000);
        for (int i = 0; i < 30; i++)
            references.Add(Reference(500 + i, 25_000_000, day: (short)(980 + i % 10), buyer: (short)(3_000 + i)));

        SniperService.DeepMarketReferenceCap(references, 20_000_000, 1000).Should().BeInRange(35_000_000, 36_000_000,
            "the quartile is taken over the same week that qualified the market, not the older 25M sales");
    }

    [Test]
    public void DeepMarketRaisesAtMostToTwiceTheCraftCost()
    {
        var references = SpreadOverDays(today: 1000, days: 7, perDay: 5, 60_000_000, 70_000_000);

        SniperService.DeepMarketReferenceCap(references, 20_000_000, 1000).Should().Be(40_000_000);
    }

    /// <summary>
    /// Below about 3.1M the craft cost target (12/11 of the cap plus 500k) is above 1.25 times the cap, so the
    /// reference cap alone would lower the target.
    /// </summary>
    [Test]
    public void ReferenceCapNeverLowersCheapHighVolumeTarget()
    {
        SniperService.HighVolumeCraftCostTarget(10_000_000, 2_000_000, 2_600_000).Should().Be(2_000_000 * 12 / 11 + 500_000);
    }

    [TestCase(30_000_000, 30_000_000)]
    [TestCase(20_000_000, 20_500_000)]
    public void HighVolumeTargetBelowReferenceCapKeepsPercentile(long percentile, long expected)
    {
        SniperService.HighVolumeCraftCostTarget(percentile, 22_000_000, 35_000_000).Should().Be(expected);
    }

    [Test]
    public void LowVolumeTargetIsTheLargerOfCraftAndReferenceCap()
    {
        SniperService.LowVolumeCraftCostTarget(33_000_000, 25_000_000, 0).Should().Be(25_000_000);
        SniperService.LowVolumeCraftCostTarget(33_000_000, 25_000_000, 36_000_000).Should().Be(33_000_000);
        SniperService.LowVolumeCraftCostTarget(33_000_000, 25_000_000, 20_000_000).Should().Be(25_000_000);
    }

    /// <summary>
    /// A bucket with about five sales a day takes the low volume snipe branch, which capped at the craft cost
    /// without the reference raise the median got.
    /// </summary>
    [Test]
    public void LowVolumeDeepMarketSnipeIsNotCappedAtCraftCost()
    {
        var fixture = Fixture.Load("DivanBootsDeepMarket.json");
        var bucket = fixture.Lookup.Values.Single();
        bucket.SetReferences(SpreadOverDays(fixture.Day, days: 7, perDay: 5, 35_000_000, 39_000_000));
        var service = CreateService(fixture);
        var found = new List<LowPricedAuction>();
        service.FoundSnipe += found.Add;

        service.TestNewAuction(fixture.Auction);

        bucket.Volume.Should().BeLessThan(10);
        var craftCostCap = (long)(fixture.CraftCosts["DIVAN_BOOTS"] * 1.08 + 750_000);
        found.Should().Contain(f => f.Finder == LowPricedAuction.FinderType.SNIPER && f.TargetPrice > craftCostCap * 21 / 20,
            "the lowest bin of the deep market, not the craft cost, limits the snipe");
    }

    /// <summary>
    /// The snipe finder caps a high volume bucket at the craft cost again; it must apply the same reference raise as
    /// the median, or a listing below the lowest bin of a deep market is still capped at the craft cost.
    /// </summary>
    [Test]
    public void DeepMarketSnipeIsNotCappedAtCraftCost()
    {
        var fixture = Fixture.Load("DivanBootsDeepMarket.json");
        var service = CreateService(fixture);
        var found = new List<LowPricedAuction>();
        service.FoundSnipe += found.Add;

        service.TestNewAuction(fixture.Auction);

        var craftCostCap = (long)(fixture.CraftCosts["DIVAN_BOOTS"] * 1.08 + 750_000);
        found.Should().Contain(f => f.Finder == LowPricedAuction.FinderType.SNIPER && f.TargetPrice > craftCostCap * 12 / 11 + 500_000,
            "the lowest bin of the deep market, not the craft cost, limits the snipe");
    }

    private const string ForgedItem = "FORGED_ITEM";
    private const long CraftCostCap = 20_000_000L * 108 / 100 + 750_000;
    private static readonly AuctionKey CleanKey = new(new(), ItemReferences.Reforge.Any, new List<KeyValuePair<string, string>>(), Tier.LEGENDARY, 1);

    /// <summary>
    /// References spread evenly between <paramref name="low"/> and <paramref name="high"/>, sold by
    /// <paramref name="sellers"/> sellers in turn to as many different buyers as there are references.
    /// </summary>
    private static ReferenceAuctions BucketFromSellers(short day, int sellers, int references, long low, long high)
    {
        var bucket = new ReferenceAuctions();
        for (int i = 0; i < references; i++)
        {
            var price = low + (high - low) * i / Math.Max(1, references - 1);
            bucket.EnqueueReference(new ReferencePrice { AuctionId = i + 1, Price = price, Day = (short)(day - i % 3), Seller = (short)(i % sellers + 1), Buyer = (short)(1_000 + i) });
        }
        return bucket;
    }

    /// <summary>
    /// Cakes of past years can not be obtained anymore, but were capped at a fixed year value (20M below year 20,
    /// 2M below year 120) plus the 1M clean cake. Production buckets of year 21 (sales 8M to 62M) and year 7 (50M to
    /// 99M) were priced at 3.2M and 23M.
    /// </summary>
    [TestCase("NewYearCakeYear21.json", 3_200_000)]
    [TestCase("NewYearCakeYear7.json", 23_000_000)]
    public void PastYearCakeIsPricedAtLowerQuartileOfItsYear(string fixtureName, long fixedYearCap)
    {
        var fixture = Fixture.Load(fixtureName);
        CreateService(fixture);
        var bucket = YearBucket(fixture);

        var monthReferences = bucket.References.Where(r => r.Day >= fixture.Day - 30).Select(r => r.Price).ToList();
        bucket.Price.Should().BeGreaterThan(fixedYearCap * 5 / 4, "the sales of the year disprove the fixed year value");
        bucket.Price.Should().BeLessThanOrEqualTo(monthReferences.Order().ElementAt(monthReferences.Count / 2), "the cap is the lower quartile, not more");
    }

    [Test]
    public void CurrentAndFutureYearCakesKeepFixedYearValue()
    {
        var currentYear = (int)Constants.SkyblockYear(DateTime.UtcNow);
        foreach (var year in new[] { currentYear, currentYear + 1 })
        {
            var fixture = CakeFixtureForYear(year);
            var service = CreateService(fixture);

            var cleanPrice = service.Lookups["NEW_YEAR_CAKE"].CleanPricePerTier[Tier.SPECIAL];
            YearBucket(fixture, year).Price.Should().BeLessThanOrEqualTo(cleanPrice + 600_000 * 11 / 10, $"a cake of year {year} can still be obtained, its sales of 8M to 62M do not lift the fixed year value");
        }
    }

    [Test]
    public void OnlyCakesBeforeCurrentYearArePastYearCakes()
    {
        SniperService.IsPastYearCake(PetBreakdown(Tier.SPECIAL, new KeyValuePair<string, string>("new_years_cake", "530")), 531).Should().BeTrue();
        SniperService.IsPastYearCake(PetBreakdown(Tier.SPECIAL, new KeyValuePair<string, string>("new_years_cake", "531")), 531).Should().BeFalse();
        SniperService.IsPastYearCake(PetBreakdown(Tier.SPECIAL, new KeyValuePair<string, string>("new_years_cake", "532")), 531).Should().BeFalse();
        SniperService.IsPastYearCake(PetBreakdown(Tier.SPECIAL), 531).Should().BeFalse();
    }

    /// <summary>
    /// Both missed cakes were resold to the same buyer. Many expensive sales to one buyer count once, so that buyer
    /// can not lift the year's price.
    /// </summary>
    [Test]
    public void OneBuyerCanNotLiftPastYearCake()
    {
        var fixture = Fixture.Load("NewYearCakeYear21.json");
        var references = new List<ReferencePrice>();
        for (int i = 0; i < 12; i++)
            references.Add(new ReferencePrice { AuctionId = i + 1, Price = 60_000_000, Day = (short)(fixture.Day - i), Seller = (short)(100 + i), Buyer = -21100 });
        for (int i = 0; i < 4; i++)
            references.Add(new ReferencePrice { AuctionId = 100 + i, Price = 5_000_000, Day = (short)(fixture.Day - i), Seller = (short)(200 + i), Buyer = (short)(300 + i) });
        var bucket = YearBucket(fixture);
        bucket.SetReferences(references);

        CreateService(fixture);

        bucket.Price.Should().BeLessThanOrEqualTo(5_000_000, "twelve sales to one buyer count as one");
    }

    /// <summary>
    /// A handful of accounts selling one old year to each other must not lift its fixed year value.
    /// </summary>
    [TestCase(4, false)]
    [TestCase(5, false)]
    [TestCase(6, true)]
    public void PastYearCakeNeedsSixSellers(int sellers, bool lifted)
    {
        var fixture = Fixture.Load("NewYearCakeYear21.json");
        var bucket = YearBucket(fixture);
        bucket.SetReferences(CakeSales(fixture.Day, sellers, buyer: i => (short)(300 + i)));

        CreateService(fixture);

        if (lifted)
            bucket.Price.Should().BeGreaterThan(30_000_000, "six sellers selling to known buyers disprove the fixed year value");
        else
            bucket.Price.Should().BeLessThan(5_000_000, $"{sellers} sellers can not lift the fixed year value");
    }

    [Test]
    public void UnknownBuyerSalesDoNotCountForPastYearCake()
    {
        var references = CakeSales(1000, 5, buyer: i => (short)(300 + i));
        references.AddRange(CakeSales(1000, 3, buyer: _ => 0, firstSeller: 50));

        SniperService.PastYearCakeReferenceCap(references, 4_000_000, 1000).Should().Be(0, "only five sellers sold to a known buyer");
        references.Add(CakeSales(1000, 1, buyer: _ => 400, firstSeller: 60)[0]);
        SniperService.PastYearCakeReferenceCap(references, 4_000_000, 1000).Should().BeGreaterThan(0);
    }

    [Test]
    public void SalesOlderThanThirtyDaysDoNotLiftPastYearCake()
    {
        SniperService.PastYearCakeReferenceCap(CakeSales(969, 8, buyer: i => (short)(300 + i)), 4_000_000, 1000).Should().Be(0, "sales from the 31st to the 33rd day back");
        SniperService.PastYearCakeReferenceCap(CakeSales(972, 8, buyer: i => (short)(300 + i)), 4_000_000, 1000).Should().Be(42_000_000,
            "the lower quartile of eight sales between 40M and 54M from the 28th to the 30th day back");
    }

    /// <summary>
    /// One sale per seller, from 40M up in 2M steps, on <paramref name="day"/> and the days before.
    /// </summary>
    private static List<ReferencePrice> CakeSales(short day, int sellers, Func<int, short> buyer, int firstSeller = 0)
    {
        var references = new List<ReferencePrice>();
        for (int i = 0; i < sellers; i++)
            references.Add(new ReferencePrice { AuctionId = 500 + firstSeller + i, Price = 40_000_000 + i * 2_000_000, Day = (short)(day - i % 3), Seller = (short)(100 + firstSeller + i), Buyer = buyer(i) });
        return references;
    }

    /// <summary>
    /// The cake fixtures hold the bucket of the auction's year and the cheap bucket of the newest year (531).
    /// </summary>
    private static ReferenceAuctions YearBucket(Fixture fixture, int? year = null)
    {
        year ??= int.Parse(fixture.Auction.FlatenedNBT["new_years_cake"]);
        return fixture.Lookup[$" Any [new_years_cake, {year}] SPECIAL 1"];
    }

    /// <summary>
    /// The year 21 fixture with its expensive bucket moved to <paramref name="year"/>.
    /// </summary>
    private static Fixture CakeFixtureForYear(int year)
    {
        var fixture = Fixture.Load("NewYearCakeYear21.json");
        var bucket = YearBucket(fixture);
        fixture.Lookup.Remove(" Any [new_years_cake, 21] SPECIAL 1");
        fixture.Lookup[$" Any [new_years_cake, {year}] SPECIAL 1"] = bucket;
        fixture.Auction.FlatenedNBT = new() { ["new_years_cake"] = year.ToString() };
        return fixture;
    }

    /// <summary>
    /// <paramref name="perDay"/> references on each of the <paramref name="days"/> days up to <paramref name="today"/>,
    /// spread evenly between <paramref name="low"/> and <paramref name="high"/>, each with its own seller and buyer.
    /// </summary>
    private static List<ReferencePrice> SpreadOverDays(short today, int days, int perDay, long low, long high)
    {
        var count = days * perDay;
        var references = new List<ReferencePrice>();
        for (int i = 0; i < count; i++)
        {
            var price = low + (high - low) * i / Math.Max(1, count - 1);
            references.Add(Reference(i + 1, price, (short)(today - i % days), (short)(1_000 + i)));
        }
        return references;
    }

    private static ReferencePrice Reference(long auctionId, long price, short day, short buyer)
        => new() { AuctionId = auctionId, Price = price, Day = day, Seller = (short)(auctionId + 1), Buyer = buyer };

    private static KeyWithValueBreakdown CleanBreakdown(params KeyValuePair<string, string>[] modifiers)
    {
        return new KeyWithValueBreakdown
        {
            Key = new AuctionKeyWithValue { Enchants = new List<Enchant>().AsReadOnly(), Modifiers = modifiers.ToList().AsReadOnly(), Tier = Tier.LEGENDARY, Count = 1 },
            ValueBreakdown = new List<SniperService.RankElem>()
        };
    }

    private static readonly AuctionKey LowExpPetKey = new(new(), ItemReferences.Reforge.Any,
        new List<KeyValuePair<string, string>> { new("candyUsed", "0"), new("exp", "0.3") }, Tier.LEGENDARY, 1);

    private static ReferenceAuctions AddSkeletonPetBuckets(SniperService service)
    {
        var bucket = BucketWithReferences(1000, 13_200_000, 13_300_000, 13_400_000, 13_500_000, 13_600_000, 13_700_000, 14_000_000, 14_500_000, 15_000_000, 16_000_000);
        var lookup = service.Lookups.GetOrAdd("PET_SKELETON", _ => new PriceLookup());
        lookup.Lookup[LowExpPetKey] = bucket;
        lookup.Lookup[new AuctionKey(new(), ItemReferences.Reforge.Any, new List<KeyValuePair<string, string>> { new("candyUsed", "0"), new("exp", "0") }, Tier.LEGENDARY, 1)] =
            BucketWithReferences(1000, 5_000_000, 5_000_000, 5_000_000, 5_000_000, 5_000_000, 5_000_000);
        lookup.Lookup[new AuctionKey(new(), ItemReferences.Reforge.Any, new List<KeyValuePair<string, string>> { new("exp", "6") }, Tier.LEGENDARY, 1)] =
            BucketWithReferences(1000, 25_700_000, 25_700_000, 25_700_000, 25_700_000, 25_700_000, 25_700_000);
        foreach (var level in lookup.Lookup.Values.Where(b => b != bucket))
            level.Price = level.References.First().Price;
        return bucket;
    }

    private static KeyWithValueBreakdown PetBreakdown(string expGroup)
    {
        return PetBreakdown(Tier.LEGENDARY, new("candyUsed", "0"), new("exp", expGroup));
    }

    private static KeyWithValueBreakdown PetBreakdown(Tier tier, params KeyValuePair<string, string>[] modifiers)
    {
        return new KeyWithValueBreakdown
        {
            Key = new AuctionKeyWithValue { Enchants = new List<Enchant>().AsReadOnly(), Modifiers = modifiers.ToList().AsReadOnly(), Tier = tier },
            ValueBreakdown = new List<SniperService.RankElem>()
        };
    }

    private static KeyWithValueBreakdown BreakdownWith(List<Enchant> enchants, params KeyValuePair<string, string>[] modifiers)
    {
        return new KeyWithValueBreakdown
        {
            Key = new AuctionKeyWithValue { Enchants = enchants.AsReadOnly(), Modifiers = modifiers.ToList().AsReadOnly() },
            ValueBreakdown = new List<SniperService.RankElem>()
        };
    }

    private static List<ReferencePrice> PetReferences(params long[] prices)
    {
        return BucketWithReferences(1000, prices).References.ToList();
    }

    private static readonly AuctionKey UnpricedHelmetKey = new(new List<Enchant> { new() { Type = Enchantment.EnchantmentType.forest_pledge, Lvl = 6 } },
        ItemReferences.Reforge.Any, new List<KeyValuePair<string, string>> { new("rarity_upgrades", "1") }, Tier.LEGENDARY, 1);

    private const long EmptyBazaarHelmetPrice = 31_000_000;

    private static ReferenceAuctions AddUnpricedHelmet(SniperService service)
    {
        return AddBucket(service, "UNPRICED_HELMET", UnpricedHelmetKey,
            BucketWithReferences(1000, 20_000_000, 22_000_000, 30_000_000, 31_000_000, 32_000_000, 33_000_000, 34_000_000, 35_000_000));
    }

    private static ReferenceAuctions AddBucket(SniperService service, string tag, AuctionKey key, ReferenceAuctions bucket, short day = 1000)
    {
        var lookup = service.Lookups.GetOrAdd(tag, _ => new PriceLookup());
        lookup.Lookup[key] = bucket;
        lookup.Lookup[new AuctionKey(new(), ItemReferences.Reforge.Any, new(), Tier.EPIC, 1)] =
            BucketWithReferences(day, 5_000_000, 5_000_000, 5_000_000, 5_000_000, 5_000_000, 5_000_000);
        return bucket;
    }

    private static AuctionKey Key(Tier tier, Enchantment.EnchantmentType type, byte level)
    {
        return new AuctionKey(new List<Enchant> { new() { Type = type, Lvl = level } }, ItemReferences.Reforge.Any, new List<KeyValuePair<string, string>>(), tier, 1);
    }

    /// <summary>
    /// The enchant book table of a full bazaar update plus the given prices.
    /// </summary>
    private static Dictionary<string, double> WithBookTable(params (string id, double price)[] extra)
    {
        var prices = JsonConvert.DeserializeObject<Dictionary<string, double>>(File.ReadAllText(Path.Combine("Mock", "NonCraftable", "EnchantBookPrices.json")));
        foreach (var (id, price) in extra)
            prices[id] = price;
        return prices;
    }

    private static KeyWithValueBreakdown Breakdown(Enchant enchant)
    {
        return new KeyWithValueBreakdown
        {
            Key = new AuctionKeyWithValue { Enchants = new List<Enchant> { enchant }.AsReadOnly(), Modifiers = new List<KeyValuePair<string, string>>().AsReadOnly() },
            ValueBreakdown = new List<SniperService.RankElem>()
        };
    }

    private static ReferenceAuctions BucketWithReferences(short day, params long[] prices)
    {
        var bucket = new ReferenceAuctions();
        for (int i = 0; i < prices.Length; i++)
            bucket.EnqueueReference(new ReferencePrice { AuctionId = i + 1, Price = prices[i], Day = (short)(day - i % 5), Seller = (short)(i + 1) });
        return bucket;
    }

    private static SniperService CreateService(Fixture fixture)
    {
        SniperService.MIN_TARGET = 0;
        SniperService.StartTime = DateTime.UtcNow.AddDays(-fixture.Day - 0.5);
        var craftCosts = new SniperServiceTests.CraftCostMock();
        foreach (var cost in fixture.CraftCosts)
            craftCosts.Costs[cost.Key] = cost.Value;
        var service = new SniperService(new HypixelItemService(null, NullLogger<HypixelItemService>.Instance), null,
            NullLogger<SniperService>.Instance, craftCosts);
        if (fixture.Bazaar.Count > 0)
            service.UpdateBazaar(new() { Timestamp = DateTime.UtcNow, Products = fixture.Bazaar.Select(BazaarProduct).ToList() });
        if (fixture.Auction == null)
            return service;
        service.Lookups[fixture.Auction.Tag] = fixture.CreateLookup();
        service.RefreshLookup(fixture.Auction.Tag);
        // Pet bucket caps need neighbouring prices and reference ages from a warm lookup.
        if (fixture.IsSkeleton)
            service.RefreshLookup(fixture.Auction.Tag);
        service.State = SniperState.FullyLoaded;
        return service;
    }

    private static dev.ProductInfo BazaarProduct(KeyValuePair<string, double> price)
    {
        return new dev.ProductInfo
        {
            ProductId = price.Key,
            SellSummary = new() { new() { PricePerUnit = price.Value, Amount = 10 } },
            BuySummery = new()
        };
    }

    private class Fixture
    {
        public short Day;
        public long LaterSalePrice;
        public Dictionary<Tier, long> CleanPricePerTier = new();
        public Dictionary<string, double> Bazaar = new();
        public Dictionary<string, double> CraftCosts = new();
        public ApiSaveAuction Auction;
        public Dictionary<string, ReferenceAuctions> Lookup = new();
        public bool IsSkeleton => Auction.Tag == "PET_SKELETON";

        public static Fixture Load(string name)
        {
            var fixture = JsonConvert.DeserializeObject<Fixture>(File.ReadAllText(Path.Combine("Mock", "NonCraftable", name)));
            fixture.Bazaar = WithBookTable(fixture.Bazaar.Select(p => (p.Key, p.Value)).ToArray());
            fixture.Auction.AuctioneerId = "00000000000000000000000000000001";
            fixture.Auction.UId = 1;
            return fixture;
        }

        public PriceLookup CreateLookup()
        {
            var lookup = new PriceLookup { CleanPricePerTier = new(CleanPricePerTier) };
            // The clean-price filter matches each buyer's first reference. Hash by tier to keep that order stable.
            if (IsSkeleton)
                lookup.Lookup = new(1, Lookup.Count, EqualityComparer<AuctionKey>.Create(Equals, key => (int)key.Tier));
            foreach (var bucket in Lookup)
                lookup.Lookup[ParseKey(bucket.Key)] = bucket.Value;
            return lookup;
        }
    }

    /// <summary>
    /// Parses the string form of an <see cref="AuctionKey"/> as written by the bucket dump.
    /// </summary>
    private static AuctionKey ParseKey(string text)
    {
        var parts = text.Replace(", ", ",").Split(' ');
        return new AuctionKey(
            ParseEnchants(parts[0]),
            Enum.Parse<ItemReferences.Reforge>(parts[1]),
            ParseModifiers(string.Join(" ", parts.Skip(2).Take(parts.Length - 4))),
            Enum.Parse<Tier>(parts[^2]),
            byte.Parse(parts[^1]));
    }

    private static List<Enchant> ParseEnchants(string text)
    {
        return text.Split(',', StringSplitOptions.RemoveEmptyEntries).Select(e => e.Split('='))
            .Select(e => new Enchant { Type = Enum.Parse<Enchantment.EnchantmentType>(e[0]), Lvl = byte.Parse(e[1]) }).ToList();
    }

    private static List<KeyValuePair<string, string>> ParseModifiers(string text)
    {
        return text.Split("],[", StringSplitOptions.RemoveEmptyEntries).Select(m => m.Trim('[', ']').Split(',', 2))
            .Where(m => m[0].Length > 0).Select(m => new KeyValuePair<string, string>(m[0], m[1])).ToList();
    }
}
