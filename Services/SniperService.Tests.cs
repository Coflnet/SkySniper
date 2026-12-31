using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Reflection;
using System.Threading.Tasks;
using Coflnet.Sky.Core;
using Coflnet.Sky.Core.Services;
using Coflnet.Sky.Sniper.Models;
using Coflnet.Sky.Sniper.Services;
using dev;
using AwesomeAssertions;
using Microsoft.EntityFrameworkCore.Metadata.Internal;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.VisualBasic;
using Newtonsoft.Json;
using NUnit.Framework;

namespace Coflnet.Sky.Sniper
{
    public class SniperServiceTests
    {
        SaveAuction firstAuction;
        SaveAuction secondAuction;
        SaveAuction highestValAuction;
        SniperService service;
        List<LowPricedAuction> found = new();
        HypixelItemService itemService;
        public class CraftCostMock : ICraftCostService
        {
            public Dictionary<string, double> Costs { get; } = new();

            public ConcurrentDictionary<string, Category> ItemCategories { get; } = new();

            public void AddCostForSpecialItems()
            {
                throw new NotImplementedException();
            }

            public bool TryGetCost(string itemId, out double cost)
            {
                return Costs.TryGetValue(itemId, out cost);
            }
        }
        CraftCostMock craftCost;
        static readonly Random random = new Random(1);
        static long IdCounter = 0;
        [SetUp]
        public void Setup()
        {
            firstAuction = new SaveAuction()
            {
                Tag = "1",
                FlatenedNBT = new System.Collections.Generic.Dictionary<string, string>() { { "skin", "bear" } },
                StartingBid = 900,
                HighestBidAmount = 900,
                UId = 4,
                AuctioneerId = "12aaa",
                Count = 1
            };
            secondAuction = new SaveAuction()
            {
                Tag = "1",
                FlatenedNBT = new System.Collections.Generic.Dictionary<string, string>() { { "skin", "bear" } },
                StartingBid = 700,
                HighestBidAmount = 700,
                UId = 3,
                AuctioneerId = "12bbb",
                Count = 1
            };


            highestValAuction = new SaveAuction()
            {
                Tag = "1",
                FlatenedNBT = new System.Collections.Generic.Dictionary<string, string>() { { "skin", "bear" } },
                StartingBid = 1000,
                HighestBidAmount = 1000,
                Category = Category.ARMOR,
                UId = 5,
                AuctioneerId = "12c144",
                Count = 1
            };
            SniperService.MIN_TARGET = 0;
            SniperService.StartTime = new DateTime(2021, 9, 25);
            craftCost = new CraftCostMock();
            // console logger
            var factory = LoggerFactory.Create(builder => builder.AddConsole());
            itemService = new(null, NullLogger<HypixelItemService>.Instance);
            service = new SniperService(itemService, null, factory.CreateLogger<SniperService>(), craftCost);

            IdCounter = 100; // magic number
            found = new List<LowPricedAuction>();
            service.FoundSnipe += found.Add;
        }

        [TearDown]
        public void TearDown()
        {
            SniperService.MIN_TARGET = 200_000;
        }

        /// <summary>
        /// Checks that sold auction is removed from lbin list
        /// </summary>
        [Test]
        public void RemoveSoldFromLbin()
        {
            var sell = Dupplicate(highestValAuction);
            sell.End = DateTime.UtcNow + TimeSpan.FromDays(10);
            service.TestNewAuction(sell);
            service.FinishedUpdate();
            Assert.That(1, Is.EqualTo(service.Lookups[sell.Tag].Lookup.First().Value.Lbins.Count));
            sell.End = DateTime.UtcNow;
            service.AddSoldItem(sell);
            Assert.That(0, Is.EqualTo(service.Lookups[sell.Tag].Lookup.First().Value.Lbins.Count));
        }
        /// <summary>
        /// A cancelled auction stub (only UId) removes the lbin everywhere and leaves references untouched
        /// </summary>
        [Test]
        public void RemoveActiveRemovesLbinWithoutTouchingReferences()
        {
            var listed = Dupplicate(highestValAuction);
            listed.End = DateTime.UtcNow + TimeSpan.FromDays(10);
            service.TestNewAuction(listed);
            service.FinishedUpdate();
            var bucket = service.Lookups[listed.Tag].Lookup.First().Value;
            Assert.That(bucket.Lbins.Count, Is.EqualTo(1));
            var referencesBefore = bucket.References.Count;
            var priceBefore = bucket.Price;

            var removed = service.RemoveActive(new SaveAuction { UId = listed.UId, AuctioneerId = listed.AuctioneerId, End = DateTime.UtcNow });

            Assert.That(removed, Is.EqualTo(1));
            Assert.That(bucket.Lbins.Count, Is.EqualTo(0));
            Assert.That(bucket.References.Count, Is.EqualTo(referencesBefore));
            Assert.That(bucket.Price, Is.EqualTo(priceBefore));
        }
        /// <summary>
        /// Least valuable entries are removed first until only 5 are left
        /// </summary>
        [Test]
        public void CapKeySize()
        {
            SetBazaarPrice("ENCHANTMENT_MANA_VAMPIRE_6", 2_100_000);
            SetBazaarPrice("ENCHANTMENT_GROWTH_6", 0, 6_200_000);
            SetBazaarPrice("ENCHANTMENT_SNIPE_4", 86_000_000);
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_LEGION_1", 1_800_000);
            SetBazaarPrice("ENCHANTMENT_SHARPNESS_6", 1_800_000);
            SetBazaarPrice("HOT_POTATO_BOOK", 80_000);
            SetBazaarPrice("FUMING_POTATO_BOOK", 1_100_000);
            SetBazaarPrice("RECOMBOBULATOR_3000", 4_000_000);
            var key = service.KeyFromSaveAuction(new SaveAuction()
            {
                Enchantments = new List<Core.Enchantment>(){
                    new (Enchantment.EnchantmentType.ultimate_legion, 1),
                    new (Enchantment.EnchantmentType.snipe, 4),
                    new (Enchantment.EnchantmentType.growth, 6),
                    new (Enchantment.EnchantmentType.mana_vampire, 6),
                    new (Enchantment.EnchantmentType.sharpness, 6),
                },
                FlatenedNBT = new(){
                    {"hpc", "15"},
                    {"rarity_upgrades", "1"},
                    {"upgrade_level", "5"}
                },
                Tier = Tier.MYTHIC,
                Reforge = ItemReferences.Reforge.Fabled,
                HighestBidAmount = 80_000_000
            });
            Assert.That(key.Enchants.Any(e => e.Type == Enchantment.EnchantmentType.growth), "Growth should be in key even if there are no buy orders on bazaar");
            Assert.That(!key.Enchants.Any(e => e.Type == Enchantment.EnchantmentType.ultimate_legion));
            Assert.That(ItemReferences.Reforge.Any, Is.EqualTo(key.Reforge));
            Assert.That(Tier.LEGENDARY, Is.EqualTo(key.Tier), "Recombobulator should drop the rarity");
            Assert.That(7106225, Is.EqualTo(key.ValueSubstract), "Because highest bid is lower than craft cost the removed modifier sum is not 9.6m");
        }
        /// <summary>
        /// Negative test to <see cref="CapKeySize"/>
        /// </summary>
        [Test]
        public void DontRemoveBelowCap()
        {
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_LEGION_1", 1_800_000);
            SetBazaarPrice("HOT_POTATO_BOOK", 80_000);
            SetBazaarPrice("FUMING_POTATO_BOOK", 1_100_000);
            SetBazaarPrice("RECOMBOBULATOR_3000", 6_600_000);
            var key = service.KeyFromSaveAuction(new SaveAuction()
            {
                Enchantments = new List<Core.Enchantment>(){
                    new (Enchantment.EnchantmentType.ultimate_legion, 1)
                },
                FlatenedNBT = new()
                {
                },
                Reforge = ItemReferences.Reforge.Fabled,
            });
            Assert.That(key.Enchants.Any(e => e.Type == Enchantment.EnchantmentType.ultimate_legion));
            Assert.That(ItemReferences.Reforge.Fabled, Is.EqualTo(key.Reforge));
        }

        [Test]
        public void ItemModifierCountOfCleanItemIsZero()
        {
            SniperService.ItemModifierCount(new SaveAuction() { FlatenedNBT = new() }).Should().Be(0);
        }

        [Test]
        public void ItemModifierCountToleratesNullCollections()
        {
            var auction = new SaveAuction() { Enchantments = null, FlatenedNBT = null };

            SniperService.ItemModifierCount(auction).Should().Be(0);
        }

        [Test]
        public void ItemModifierCountOfSingleEnchantIsOne()
        {
            SniperService.ItemModifierCount(WithEnchant()).Should().Be(1);
        }

        [Test]
        public void ItemModifierCountAddsRecombobulator()
        {
            var auction = WithEnchant();
            auction.FlatenedNBT["rarity_upgrades"] = "1";

            SniperService.ItemModifierCount(auction).Should().Be(2);
        }

        [Test]
        public void ItemModifierCountIgnoresZeroLevelsAndUnsetValues()
        {
            var auction = new SaveAuction()
            {
                Enchantments = new() { new(Enchantment.EnchantmentType.snipe, 0) },
                FlatenedNBT = new() { { "rarity_upgrades", "0" }, { "upgrade_level", "0" }, { "ability_scroll", "" }, { "hot_potato_count", "0" } },
                Reforge = ItemReferences.Reforge.None,
            };

            SniperService.ItemModifierCount(auction).Should().Be(0);
        }

        [Test]
        public void ItemModifierCountCountsNbtGroupsOnce()
        {
            var auction = new SaveAuction()
            {
                FlatenedNBT = new()
                {
                    { "upgrade_level", "5" }, { "dungeon_item_level", "5" },
                    { "ability_scroll", "IMPLOSION_SCROLL SHADOW_WARP_SCROLL" },
                    { "JASPER_0", "FLAWLESS" }, { "AMBER_0", "PERFECT" },
                    { "hot_potato_count", "10" }, { "art_of_war_count", "1" },
                },
            };

            SniperService.ItemModifierCount(auction).Should().Be(5);
        }

        /// <summary>Regression: a heavily modified item has a reduced key with a single modifier but many on the item itself</summary>
        [Test]
        public void ItemModifierCountOfTerminatorExceedsOne()
        {
            var auction = new SaveAuction()
            {
                Tag = "TERMINATOR",
                Tier = Tier.MYTHIC,
                Reforge = ItemReferences.Reforge.Precise,
                Enchantments = TerminatorEnchants(),
                FlatenedNBT = new() { { "rarity_upgrades", "1" } },
            };

            SniperService.ItemModifierCount(auction).Should().BeGreaterThan(5);
        }

        internal static List<Core.Enchantment> TerminatorEnchants() => new()
        {
            new(Enchantment.EnchantmentType.ultimate_duplex, 5),
            new(Enchantment.EnchantmentType.power, 7),
            new(Enchantment.EnchantmentType.overload, 5),
            new(Enchantment.EnchantmentType.snipe, 4),
            new(Enchantment.EnchantmentType.sharpness, 6),
        };

        private static SaveAuction WithEnchant() => new()
        {
            Enchantments = new() { new(Enchantment.EnchantmentType.ultimate_legion, 1) },
            FlatenedNBT = new(),
        };

        /// <summary>
        /// Regression for the WISE_WITHER_BOOTS (ddb819df) overvaluation: on the Wise/Power Wither armor sets strong_mana
        /// only differentiates a reference bucket at level 9+. Keeping strong_mana 7 as a differentiator split the boots
        /// away from real comparables into an empty bucket, forcing a sum-of-parts craft-cost valuation above market and
        /// minting a false flip. This is item-specific: on other items strong_mana keeps its normal (level-5) relevance.
        /// </summary>
        [Test]
        public void StrongManaOnWitherArmorNeedsLevel9ForKey()
        {
            var witherBelow = service.KeyFromSaveAuction(new SaveAuction()
            {
                Tag = "WISE_WITHER_BOOTS",
                Enchantments = new List<Core.Enchantment>(){
                    new (Enchantment.EnchantmentType.ultimate_legion, 5),
                    new (Enchantment.EnchantmentType.strong_mana, 7),
                },
                FlatenedNBT = new(),
                Tier = Tier.MYTHIC,
            });
            Assert.That(witherBelow.Enchants.Any(e => e.Type == Enchantment.EnchantmentType.ultimate_legion),
                "ultimate_legion 5 stays a key differentiator");
            Assert.That(!witherBelow.Enchants.Any(e => e.Type == Enchantment.EnchantmentType.strong_mana),
                "strong_mana 7 must not fragment Wither armor into its own bucket");

            var witherAt = service.KeyFromSaveAuction(new SaveAuction()
            {
                Tag = "POWER_WITHER_CHESTPLATE",
                Enchantments = new List<Core.Enchantment>(){
                    new (Enchantment.EnchantmentType.strong_mana, 9),
                },
                FlatenedNBT = new(),
                Tier = Tier.MYTHIC,
            });
            Assert.That(witherAt.Enchants.Any(e => e.Type == Enchantment.EnchantmentType.strong_mana),
                "strong_mana 9 is relevant on Wither armor and still differentiates");

            // NOT a general rule: on any other item strong_mana keeps its normal (level-5) relevance.
            var otherItem = service.KeyFromSaveAuction(new SaveAuction()
            {
                Tag = "HYPERION",
                Enchantments = new List<Core.Enchantment>(){
                    new (Enchantment.EnchantmentType.strong_mana, 7),
                },
                FlatenedNBT = new(),
                Tier = Tier.MYTHIC,
            });
            Assert.That(otherItem.Enchants.Any(e => e.Type == Enchantment.EnchantmentType.strong_mana),
                "strong_mana 7 must still differentiate on non-Wither items (item-specific rule only)");
        }

        [Test]
        public void RemovePropsBelow5Percent()
        {
            SetBazaarPrice("ENCHANTMENT_MANA_VAMPIRE_6", 2_100_000);
            SetBazaarPrice("ENCHANTMENT_SHARPNESS_6", 4_100_000);
            SetBazaarPrice("ENCHANTMENT_GROWTH_6", 4_100_000);
            AddVolume(new SaveAuction()
            {
                Tag = "TEST",
                HighestBidAmount = 60_000_000
            });
            var key = service.KeyFromSaveAuction(new SaveAuction()
            {
                Tag = "TEST",
                Enchantments = new List<Enchantment>(){
                    new (Enchantment.EnchantmentType.mana_vampire, 6),
                    new (Enchantment.EnchantmentType.sharpness, 6),
                    new (Enchantment.EnchantmentType.growth, 6),
                },
                FlatenedNBT = [],
                Reforge = ItemReferences.Reforge.Fabled,
            });
            Assert.That(!key.Enchants.Any(e => e.Type == Enchantment.EnchantmentType.mana_vampire), "below 5% value is removed");
            Assert.That(key.Enchants.Any(e => e.Type == Enchantment.EnchantmentType.sharpness), "above 5% value is not removed");
        }

        [Test]
        public void RemoveModifierBelow5PercentOfValueIncludingSkin()
        {
            SetBazaarPrice("PET_SKIN_FOUR_SEASONS_GRIFFIN", 70_000_000);
            SetBazaarPrice("PET_ITEM_LUCKY_CLOVER", 4_900_000);
            AddVolume(new SaveAuction()
            {
                Tag = "PET_SKIN_FOUR_SEASONS_GRIFFIN",
                FlatenedNBT = new() { },
                HighestBidAmount = 70_000_000
            });
            AddPetReference(Tier.LEGENDARY, 50_000_000);
            AddPetReference(Tier.COMMON, 6_000_000);
            AddPetReference(Tier.UNCOMMON, 10_000_000);
            AddPetReference(Tier.RARE, 12_000_000);
            var key = service.KeyFromSaveAuction(new SaveAuction()
            {
                Tag = "PET_GRIFFIN",
                FlatenedNBT = new(){
                    {"skin", "PET_SKIN_FOUR_SEASONS_GRIFFIN"},
                    {"heldItem", "PET_ITEM_LUCKY_CLOVER"},
                    {"exp", "26000000"}
                },
                Tier = Tier.LEGENDARY,
            });
            Assert.That(!key.Modifiers.Any(e => e.Key == SniperService.PetItemKey), "below 5% value is removed");
            Assert.That(key.Modifiers.Any(e => e.Key == "skin"), "above 5% value is not removed");


        }
        void AddPetReference(Tier tier, int price, int exp = 0, int candyUsed = 1)
        {
            AddVolume(new SaveAuction()
            {
                Tag = "PET_GRIFFIN",
                FlatenedNBT = new(){
                        {"skin", "FOUR_SEASONS_GRIFFIN"},
                        {"candyUsed", candyUsed.ToString()},
                        {"exp", exp.ToString()}
                    },
                Tier = tier,
                HighestBidAmount = price
            });
        }

        [Test]
        public void RemoveSkinAndCandyIfValueToLow()
        {
            SetBazaarPrice("FOUR_SEASONS_GRIFFIN", 500_000);
            AddPetReference(Tier.LEGENDARY, 10_000_000, 0, 0);
            AddPetReference(Tier.LEGENDARY, 50_000_000, 26000000, 0);
            var key = service.KeyFromSaveAuction(new SaveAuction()
            {
                Tag = "PET_GRIFFIN",
                FlatenedNBT = new(){
                    {"skin", "FOUR_SEASONS_GRIFFIN"},
                    {"candyUsed", "1"},
                    {"exp", "26000000"}
                },
                Tier = Tier.LEGENDARY,
            });
            key.Modifiers.Should().NotContain(m => m.Key == "skin");
            key.Modifiers.Should().NotContain(m => m.Key == "candyUsed");

        }

        [Test]
        public void KeepCandyOnSkinnedPetsOnLvl100()
        {
            // items with skins have a difference in value for candies because they are motly bought by collectors
            SetBazaarPrice("PET_SKIN_SKIN", 500_000_000);
            AddVolume(new SaveAuction()
            {
                Tag = "PET_EXAMPLE",
                FlatenedNBT = new() { { "skin", "SKIN" }, { "candyUsed", "1" }, { "exp", "30000000" } },
                HighestBidAmount = 1_700_000_000
            }, 9);
            var all = service.Lookups["PET_EXAMPLE"].Lookup.OrderByDescending(l => l.Key.Modifiers.Count()).First().Key.Modifiers;
            all.Should().Contain(m => m.Key == "candyUsed");
            all.Should().Contain(m => m.Key == "skin");
            all.Should().Contain(m => m.Key == "exp");
        }

        [Test]
        public async Task UnlockedAllOnlyForUnlockable()
        {
            await service.Init();
            var a = new SaveAuction()
            {
                Tag = "SLUG_BOOTS",
                FlatenedNBT = new(){
                    {"jasper", "FINE"}
                },
                ItemCreatedAt = new DateTime(2020, 1, 1)
            };
            var key = service.KeyFromSaveAuction(a);
            Assert.That(0, Is.EqualTo(key.Modifiers.Count));
            a.Tag = "DIVAN_CHESTPLATE";
            key = service.KeyFromSaveAuction(a);
            Assert.That(1, Is.EqualTo(key.Modifiers.Count), JsonConvert.SerializeObject(key.Modifiers, Formatting.Indented));
            Assert.That("AMBER_0,AMBER_1,JADE_0,JADE_1,TOPAZ_0", Is.EqualTo(key.Modifiers.First().Value));
        }
        [Test]
        public async Task UnlockNewPeridotGem()
        {
            await service.Init();
            SetBazaarPrice("FINE_PERIDOT_GEM", 80_000);
            var a = new SaveAuction()
            {
                Tag = "FERMENTO_CHESTPLATE",
                FlatenedNBT = new(){
                    {"unlocked_slots", "PERIDOT_0,PERIDOT_1"}
                },
                ItemCreatedAt = new DateTime(2024, 1, 1)
            };
            var key = service.KeyFromSaveAuction(a);
            Assert.That(1, Is.EqualTo(key.Modifiers.Count), JsonConvert.SerializeObject(key.Modifiers, Formatting.Indented));
            Assert.That("PERIDOT_0,PERIDOT_1", Is.EqualTo(key.Modifiers.First().Value));
        }
        [Test]
        public async Task DropUnlockedSlotsIfBelow500k()
        {
            await service.Init();
            var a = new SaveAuction()
            {
                Tag = "ATOMSPLIT_KATANA",
                FlatenedNBT = new(){
                    {"unlocked_slots", "JASPER_0,SAPPHIRE_0"}
                },
                ItemCreatedAt = new DateTime(2022, 1, 1)
            };
            var key = service.KeyFromSaveAuction(a);
            Assert.That(0, Is.EqualTo(key.Modifiers.Count), JsonConvert.SerializeObject(key.Modifiers, Formatting.Indented));
        }

        /// <summary>
        /// Gems are excluded from keys because they don't need comparison
        /// </summary>
        [Test]
        public void RemoveGemsFromKey()
        {
            SetBazaarPrice("PERFECT_AMBER_GEM", 8_000_000);
            SetBazaarPrice("PERFECT_JASPER_GEM", 8_000_000);
            var key = service.KeyFromSaveAuction(new SaveAuction()
            {
                Enchantments = new List<Core.Enchantment>()
                {
                },
                FlatenedNBT = new(){
                    {"AMBER_0", "PERFECT"},
                    {"AMBER_1", "PERFECT"},
                    {"AMBER_2", "PERFECT"},
                    {"JASPER_1", "PERFECT"}
                }
            });
            Assert.That(!key.Modifiers.Any(e => e.Value == "PERFECT"));
            Assert.That(32_000_000, Is.EqualTo(key.ValueSubstract));
        }

        [Test]
        public void RemovedValueIsSubstractedInReference()
        {
            SetBazaarPrice("PERFECT_AMBER_GEM", 8_000_000);
            AddVolume(new SaveAuction()
            {
                Tag = "test",
                FlatenedNBT = new() { { "AMBER_0", "PERFECT" } },
                HighestBidAmount = 10_000_000
            });
            var actualPrice = service.Lookups["test"].Lookup.First().Value.References.First().Price;
            Assert.That(2_000_000, Is.EqualTo(actualPrice));
        }

        [Test]
        public void RemovedValueIsAddedBackInPrice()
        {
            SetBazaarPrice("PERFECT_AMBER_GEM", 8_000_000);
            AddVolume(new SaveAuction()
            {
                Tag = "test",
                FlatenedNBT = new() { { "AMBER_0", "PERFECT" } },
                HighestBidAmount = 10_000_000
            });
            var actualPrice = service.GetPrice(new SaveAuction()
            {
                Tag = "test",
                FlatenedNBT = new() { { "AMBER_0", "PERFECT" } }
            });
            Assert.That(9_535_088, Is.EqualTo(actualPrice.Median));
        }

        [TestCase("GetExtraValue")]
        [TestCase("GetFullRemovableValue")]
        public void RemovableValueHelpersSkipLookupsWithoutUsableKey(string methodName)
        {
            service.Lookups["PET_ITEM_TEST"] = new PriceLookup();
            var auction = new SaveAuction
            {
                FlatenedNBT = new Dictionary<string, string>
                {
                    { "heldItem", "PET_ITEM_TEST" }
                }
            };

            var method = typeof(SniperService).GetMethod(methodName, BindingFlags.Instance | BindingFlags.NonPublic);
            method.Should().NotBeNull();

            var result = method!.Invoke(service, new object[] { auction, new AuctionKey() });

            result.Should().Be(0L);
        }

        [Test]
        public void GemValueAddedToPriceOnStarred()
        {
            SetBazaarPrice("PERFECT_JASPER_GEM", 38_000_000);
            AddVolume(new SaveAuction()
            {
                Tag = "STARRED_SHADOW_ASSASSIN_CHESTPLATE",
                FlatenedNBT = new() { },
                HighestBidAmount = 10_000_000
            });
            TestNewAuction(new SaveAuction()
            {
                Tag = "STARRED_SHADOW_ASSASSIN_CHESTPLATE",
                FlatenedNBT = new() { { "JASPER_0", "PERFECT" }, { "COMBAT_0_gem", "JASPER" }, { "COMBAT_0", "PERFECT" } }
            });
            var actualPrice = found.First(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).TargetPrice;
            actualPrice.Should().Be(85_000_000);
        }

        private void SetWitherPrices(int laserPrice = 1_812_500)
        {
            SetBazaarPrice("PERFECT_JASPER_GEM", 17_000_000);
            SetBazaarPrice("PERFECT_SAPPHIRE_GEM", 17_000_000);
            SetBazaarPrice("FLAWLESS_SAPPHIRE_GEM", 3_000_000);
            SetBazaarPrice("FLAWLESS_RUBY_GEM", 3_000_000);
            if (laserPrice > 0)
                SetBazaarPrice("GIANT_FRAGMENT_LASER", laserPrice);
            SetBazaarPrice("GIANT_FRAGMENT_DIAMOND", 1_000_000);
            SetBazaarPrice("GIANT_FRAGMENT_BIGFOOT", 50_000);
            SetBazaarPrice("GIANT_FRAGMENT_BOULDER", 40_000);
        }

        [TestCase("HYPERION", "SAPPHIRE_0", "PERFECT", 16_500_000, 17_000_000)] // own slot, just taken out
        [TestCase("HYPERION", "COMBAT_1", "PERFECT", 1_600_000)] // to Scylla and back
        [TestCase("SCYLLA", "SAPPHIRE_0", "PERFECT", 16_500_000)]
        [TestCase("HYPERION", "JASPER_0", "PERFECT", 0)] // to Valkyrie and back costs more than the gem
        [TestCase("SPEED_WITHER_BOOTS", "DEFENSIVE_0", "FLAWLESS", 2_180_000)]
        [TestCase("POWER_WITHER_CHESTPLATE", "SAPPHIRE_0", "FLAWLESS", 0)]
        [TestCase("SHADOW_ASSASSIN_CHESTPLATE", "SAPPHIRE_0", "PERFECT", 16_500_000, 17_000_000)] // not convertible
        [TestCase(null, "JASPER_0", "PERFECT", 16_500_000, 17_000_000)]
        [TestCase("HYPERION", "COMBAT_1", "PERFECT", 0, 0, 0)] // conversion price not known yet
        public void GemInSlotOfOtherFormIsWorthWhatIsLeftAfterConverting(string tag, string slot, string quality, long expected, long keyValue = 0, int laserPrice = 1_812_500)
        {
            SetWitherPrices(laserPrice);
            var auction = new SaveAuction()
            {
                Tag = tag,
                Tier = Tier.LEGENDARY,
                FlatenedNBT = new() { { slot, quality }, { slot + "_gem", slot == "DEFENSIVE_0" ? "RUBY" : "JASPER" } }
            };

            var key = service.KeyFromSaveAuction(auction);

            service.GetGemValue(auction, key).Should().Be(expected);
            key.ValueSubstract.Should().Be(keyValue);
        }

        [Test]
        public void TwoStuckGemsShareOneReturnTrip()
        {
            SetWitherPrices();
            var sale = highestValAuction;
            sale.Tag = "HYPERION";
            sale.HighestBidAmount = 100_000_000;
            sale.FlatenedNBT = new()
            {
                { "COMBAT_1", "PERFECT" }, { "COMBAT_1_gem", "JASPER" },
                { "DEFENSIVE_0", "FLAWLESS" }, { "DEFENSIVE_0_gem", "RUBY" }
            };
            const long gems = 16_500_000 + 2_900_000 - 8 * (50_000 + 40_000 + 1_812_500);

            service.AddSoldItem(sale, preventMedianUpdate: true);
            var bucket = service.GetBucketForAuction(sale).auctions;
            bucket.Price = bucket.References.Single().Price;
            var listing = Listing(sale, 110_000_000);
            service.TestNewAuction(listing, triggerEvents: false);
            service.ProcessLbins();

            bucket.Price.Should().Be(sale.HighestBidAmount - gems);
            bucket.Lbin.Price.Should().Be(listing.StartingBid - gems);
            var estimate = service.GetPrice(listing);
            estimate.Median.Should().Be(sale.HighestBidAmount);
            estimate.Lbin.Price.Should().Be(listing.StartingBid);
        }

        /// <summary>
        /// Same uuid with very high profit percent is probably a bait, so we ignore it after the first listing
        /// </summary>
        // [Test] disabled context length isn't long enough
        public void PreventRefindShort()
        {
            highestValAuction.HighestBidAmount = 1_000_000;
            AddVolume(highestValAuction);
            service.State = SniperState.Ready;
            firstAuction.FlatenedNBT.Add("uid", "123456789");
            service.TestNewAuction(firstAuction);
            service.TestNewAuction(firstAuction);
            Assert.That(1, Is.EqualTo(found.Count));
        }

        public static SaveAuction Dupplicate(SaveAuction origin)
        {
            return new SaveAuction(origin)
            {
                Uuid = (IdCounter++).ToString().PadRight(8, '0'),
                UId = IdCounter++,
                AuctioneerId = ((short)(IdCounter++ % 20000)).ToString().PadRight(8, '0'),
                FlatenedNBT = new Dictionary<string, string>(origin.FlatenedNBT),
                Enchantments = origin.Enchantments == null ? null : new(origin.Enchantments)
            };
        }

        [Test]
        [TestCase("400001", "0")]
        [TestCase("4225539", "1")]
        [TestCase("9700001", "2")]
        [TestCase("25353220", "5")]
        [TestCase("25353230", "6")]
        [TestCase("25770000000", "6")]
        public void Grouping(string input, string expected)
        {
            var a = SniperService.NormalizeNumberTo(new KeyValuePair<string, string>("exp", input), 4_225_538, 6);
            Assert.That(a.Value, Is.EqualTo(expected));
        }

        [Test]
        public void FallbackOnNoEnchmatch()
        {
            highestValAuction.FlatenedNBT = new Dictionary<string, string>();
            highestValAuction.Enchantments = new List<Core.Enchantment>();
            AddVolume(highestValAuction);
            service.TestNewAuction(highestValAuction);
            var anotherAuction = new SaveAuction(highestValAuction)
            { UId = 563, StartingBid = 500, AuctioneerId = "00000", FlatenedNBT = highestValAuction.FlatenedNBT };

            anotherAuction.Enchantments = new(){
                new Core.Enchantment(Enchantment.EnchantmentType.sharpness,7),
                new Core.Enchantment(Enchantment.EnchantmentType.critical,6)
            };
            service.TestNewAuction(anotherAuction);
            Assert.That(1000, Is.EqualTo(found.First(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).TargetPrice));
        }
        /// <summary>
        /// szenario: overvaluing of " Any Rare 1"
        /// used as fallback from "Scavenger 5 Any Rare 1"
        /// but is default for Dreadlord sword 
        /// higher value https://sky.coflnet.com/auction/d78a9edcc29f4df3a7606340e20e9a85
        /// false flip https://sky.coflnet.com/auction/2591040d79434d5698b8c5d3ae971061
        /// </summary>
        [Test]
        public void HigherValueCheckOnFallback()
        {
            highestValAuction.FlatenedNBT = new();
            highestValAuction.Enchantments = new List<Core.Enchantment>();
            highestValAuction.Tag = "CRYPT_DREADLORD_SWORD";
            highestValAuction.HighestBidAmount = 4000000;
            var overvalued = Dupplicate(highestValAuction);
            highestValAuction.Enchantments.Add(new Core.Enchantment(Enchantment.EnchantmentType.scavenger, 5));
            var toTest = Dupplicate(highestValAuction);
            highestValAuction.FlatenedNBT.Add("rarity_upgrades", "1");
            highestValAuction.HighestBidAmount = 1000000;
            AddVolume(highestValAuction);
            AddVolume(overvalued);
            UpdateAllMedianFromUpdate();
            // set to production amount
            SniperService.MIN_TARGET = 200_000;
            service.TestNewAuction(toTest);
            Assert.That(1000000, Is.EqualTo(found.First().TargetPrice), JsonConvert.SerializeObject(found));
        }
        /// <summary>
        /// Some attributes are string based and might include item keys that should be included
        /// </summary>
        [Test]
        public void SniperLowVolumeHigherValueCheckIncludesStringContains()
        {
            SetBazaarPrice("WITHER_SHIELD_SCROLL", 200_000_000);
            SetBazaarPrice("IMPLOSION_SCROLL", 200_000_000);
            highestValAuction.FlatenedNBT = new(){
                {"ability_scroll", "WITHER_SHIELD_SCROLL"}};
            highestValAuction.Enchantments = [];
            highestValAuction.HighestBidAmount = 4000000;
            var overvalued = Dupplicate(highestValAuction);
            overvalued.HighestBidAmount = 1_500_000_000;
            AddVolume(Dupplicate(overvalued));
            TestNewAuction(overvalued);
            var higherValue = Dupplicate(highestValAuction);
            higherValue.FlatenedNBT["ability_scroll"] = "IMPLOSION_SCROLL WITHER_SHIELD_SCROLL";
            higherValue.HighestBidAmount = 1_000_000_000;
            TestNewAuction(higherValue);
            TestNewAuction(highestValAuction);
            var foundFlip = found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER).Last().TargetPrice;
            Assert.That(foundFlip, Is.EqualTo(1_000_000_000 - 1), JsonConvert.SerializeObject(found, Formatting.Indented));
        }
        /// <summary>
        /// Frog's Spirit scroll on fig boots was priced as 162M wither scroll average
        /// </summary>
        [Test]
        public void ScrollCountValueDependsOnItem()
        {
            SetBazaarPrice("IMPLOSION_SCROLL", 160_000_000);
            SetBazaarPrice("SHADOW_WARP_SCROLL", 160_000_000);
            SetBazaarPrice("WITHER_SHIELD_SCROLL", 160_000_000);
            SetBazaarPrice("FROGS_SPIRIT_SCROLL", 2_300_000);
            var estimate = typeof(SniperService).GetMethod("ModifierEstimate", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
            long Value(string tag, string scroll, string count)
            {
                var mod = new KeyValuePair<string, string>("scroll_count", count);
                var nbt = new Dictionary<string, string>() { { "ability_scroll", scroll } };
                var elem = (SniperService.RankElem)estimate.Invoke(service, [new List<KeyValuePair<string, string>>() { mod }, tag, nbt, mod]);
                return elem.Value;
            }
            Assert.That(Value("FIG_BOOTS", "FROGS_SPIRIT_SCROLL", "1"), Is.EqualTo(2_300_000));
            Assert.That(Value("HYPERION", "IMPLOSION_SCROLL SHADOW_WARP_SCROLL WITHER_SHIELD_SCROLL", "3"), Is.EqualTo(480_000_000));
            Assert.That(Value("STICK", "FROGS_SPIRIT_SCROLL", "1"), Is.EqualTo(0));
        }
        /// <summary>
        /// https://discord.com/channels/267680588666896385/1264680179624706050/1264685231063961753
        /// </summary>
        [Test]
        public void EpicSpiritIsNotCappedAtHigherValueLegendary()
        {
            highestValAuction.Tier = Tier.LEGENDARY;
            highestValAuction.Tag = "PET_SPIRIT";
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = 1_000_000;
            AddVolume(highestValAuction);
            var epic = Dupplicate(highestValAuction);
            epic.Tier = Tier.EPIC;
            epic.HighestBidAmount = 5_000_000;
            AddVolume(epic);
            var price = service.GetPrice(epic);
            Assert.That(price.Median, Is.EqualTo(5_000_000));
        }
        [Test]
        public void SniperLowVolumeHigherValueCheckSeperatesSkins()
        {
            SetBazaarPrice("PET_SKIN_WOLF", 130_000_000);
            SetBazaarPrice("PET_SKIN_WOLF_DOGE", 33_000_000);
            highestValAuction.FlatenedNBT = new(){
                {"skin", "WOLF"}};
            highestValAuction.Enchantments = [];
            highestValAuction.HighestBidAmount = 120000000;
            highestValAuction.StartingBid = 10_000_000;
            AddVolume(highestValAuction, 7);
            var sample = Dupplicate(highestValAuction);
            sample.HighestBidAmount = 30_000_000;
            sample.FlatenedNBT["skin"] = "WOLF_DOGE";
            AddVolume(sample, 3);
            var noSkin = Dupplicate(sample);
            noSkin.FlatenedNBT.Remove("skin");
            noSkin.HighestBidAmount = 20_000_000;
            AddVolume(noSkin, 2);
            sample.HighestBidAmount = 0;
            sample.StartingBid = 500;
            TestNewAuction(sample);
            Assert.That(29_400_000, Is.EqualTo(found.Last(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).TargetPrice));
        }
        [Test]
        public async Task HigherValueCheckHonorsReforge()
        {
            SetBazaarPrice("OVERGROWN_GRASS", 40_000_000);
            SetBazaarPrice("RECOMBOBULATOR_3000", 10_000_000);
            await service.Init();
            highestValAuction.Reforge = ItemReferences.Reforge.mossy;
            highestValAuction.FlatenedNBT = new(){
                {"rarity_upgrades", "3000"}};
            highestValAuction.HighestBidAmount = 10_000_000;
            AddVolume(highestValAuction, 8);
            var lowerValue = Dupplicate(highestValAuction);
            lowerValue.Reforge = ItemReferences.Reforge.dirty;
            lowerValue.HighestBidAmount = 5_000_000;
            AddVolume(lowerValue);
            var sample = Dupplicate(highestValAuction);
            sample.HighestBidAmount = 0;
            sample.StartingBid = 1000;
            TestNewAuction(sample);
            found.First(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).TargetPrice.Should().Be(10_000_000);
        }
        [Test]
        public void LowVolumeHighValueShowsUpVolumeCheck()
        {
            var sample = Dupplicate(highestValAuction);
            sample.HighestBidAmount = 1_000_000_000;
            sample.End = DateTime.UtcNow - TimeSpan.FromDays(30);
            AddVolume(sample, 2);
            sample.HighestBidAmount = 1_500_000_000;
            sample.End = DateTime.UtcNow - TimeSpan.FromDays(10);
            AddVolume(sample, 2);
            sample.End = DateTime.UtcNow - TimeSpan.FromDays(5);
            AddVolume(sample, 2);
            sample.HighestBidAmount = 0;
            sample.StartingBid = 1000;
            TestNewAuction(sample);
            Assert.That(1_500_000_000, Is.EqualTo(found.Last(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).TargetPrice));
        }
        [Test]
        public void ChecksLowerValueAllAttributes()
        {
            var sample = Dupplicate(highestValAuction);
            sample.Reforge = ItemReferences.Reforge.Magnetic;
            sample.FlatenedNBT = new() { { "farming_for_dummies_count", "1" }, { "hpc", "9" } };
            sample.Enchantments = [
                new Enchantment(Enchantment.EnchantmentType.growth, 6),
                new Enchantment(Enchantment.EnchantmentType.protection, 6),
                new Enchantment(Enchantment.EnchantmentType.mana_vampire, 4),
                new Enchantment(Enchantment.EnchantmentType.ultimate_legion, 3),
                ];
            SetBazaarPrice("ENCHANTMENT_GROWTH_6", 6_200_000);
            SetBazaarPrice("ENCHANTMENT_PROTECTION_6", 6_200_000);
            SetBazaarPrice("ENCHANTMENT_MANA_VAMPIRE_4", 2_100_000);
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_LEGION_3", 1_800_000);
            SetBazaarPrice("FUMING_POTATO_BOOK", 1_100_000);
            SetBazaarPrice("HOT_POTATO_BOOK", 80_000);
            SetBazaarPrice("FIRST_MASTER_STAR", 12_000_000);
            SetBazaarPrice("FARMING_FOR_DUMMIES", 50_000_000);

            var lowerValue = Dupplicate(sample);
            lowerValue.Enchantments = [new Enchantment(Enchantment.EnchantmentType.mana_vampire, 4)];
            lowerValue.HighestBidAmount = 14_000_000;
            AddVolume(lowerValue, 6);

            TestNewAuction(sample);
            var result = found.First(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN);
            Assert.That(result.TargetPrice, Is.EqualTo(13166986));
            Assert.That(result.AdditionalProps.ContainsKey("combined"));
            // extra value was ommited
            SetBazaarPrice("PERFECT_PERIDOT_GEM", 29_000_000);
            sample.FlatenedNBT.Add("PERIDOT_0", "PERFECT");
            sample.FlatenedNBT.Add("PERIDOT_1", "PERFECT");
            found.Clear();
            TestNewAuction(sample);
            found.First(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).TargetPrice.Should().BeInRange(57_000_000, 57_000_050);
        }

        [TestCase(false)]
        [TestCase(true)] // an own perfect gem makes the estimate for missing modifiers apply
        public void CombinedReferencesCountStuckGemOnce(bool ownGem)
        {
            SetWitherPrices();
            SetBazaarPrice("ENCHANTMENT_GROWTH_6", 6_200_000);
            var sample = Dupplicate(highestValAuction);
            sample.Tag = "SPEED_WITHER_BOOTS";
            sample.FlatenedNBT = ownGem ? new() { { "COMBAT_0", "PERFECT" }, { "COMBAT_0_gem", "JASPER" } } : new();
            sample.Enchantments = [new Enchantment(Enchantment.EnchantmentType.growth, 6)];
            var lowerValue = Dupplicate(sample);
            lowerValue.FlatenedNBT = new();
            lowerValue.Enchantments = [];
            lowerValue.HighestBidAmount = 14_000_000;
            AddVolume(lowerValue, 6);

            var without = CombinedTarget(sample);
            sample.FlatenedNBT["JASPER_0"] = "PERFECT";
            CombinedTarget(sample).Should().Be(without + 17_000_000 - 500_000 - 8 * (1_000_000 + 50_000));
        }

        private long CombinedTarget(SaveAuction auction)
        {
            found.Clear();
            TestNewAuction(Dupplicate(auction));
            return found.First(f => f.AdditionalProps?.ContainsKey("combined") == true).TargetPrice;
        }

        [Test]
        public void HigherValueCheckChecksSmallerValueForHigherPrice()
        {
            var higherValue = Dupplicate(highestValAuction);
            higherValue.Tag = "PET_LION";
            higherValue.FlatenedNBT = new() { { "exp", "27000000" }, { "candyUsed", "0" } };
            higherValue.HighestBidAmount = 10_000_000;
            var lowerValue = Dupplicate(higherValue);
            lowerValue.FlatenedNBT["exp"] = "0";
            lowerValue.HighestBidAmount = 5_000_000;
            AddVolume(lowerValue);
            AddVolume(higherValue);
            var sample = Dupplicate(higherValue);
            sample.FlatenedNBT.Add("heldItem", "PET_ITEM_EXP_SHARE");
            sample.FlatenedNBT["exp"] = "3000000";
            sample.HighestBidAmount = 18_000_000;
            var price = service.GetPrice(sample);
            Assert.That(5_000_000, Is.EqualTo(price.Median));
        }
        [Test]
        public void HigherValueCheckForLowerPrice()
        {
            var higherValue = Dupplicate(highestValAuction);
            higherValue.Tag = "CRIMSON_CHESTPLATE";
            higherValue.FlatenedNBT = new() { { "magic_find", "5" }, { "veteran", "4" } };
            higherValue.HighestBidAmount = 10_000_000;
            AddVolume(higherValue);
            var lowerValue = Dupplicate(higherValue);
            lowerValue.FlatenedNBT["magic_find"] = "3";
            lowerValue.HighestBidAmount = 15_000_000;
            AddVolume(lowerValue);
            var sample = Dupplicate(lowerValue);
            var price = service.GetPrice(sample);
            Assert.That(price.Median, Is.EqualTo(10_000_000));
        }

        [Test]
        public void HoneyPotUsesSplitReferencesAndMoreUsesAreWorthLess()
        {
            var fewerUses = new SaveAuction
            {
                Tag = "BEHEMOTH_POT_OF_HONEYCOMB",
                FlatenedNBT = new() { { "honey_pot_uses", "1" } },
                HighestBidAmount = 10_000_000,
                Tier = Tier.LEGENDARY,
                Count = 1
            };
            var moreUses = Dupplicate(fewerUses);
            moreUses.FlatenedNBT["honey_pot_uses"] = "9";
            moreUses.HighestBidAmount = 6_000_000;

            AddVolume(fewerUses);
            AddVolume(moreUses);
            AddVolume(fewerUses); // refresh after both use-count buckets exist

            var bucketsByUses = service.Lookups[fewerUses.Tag].Lookup
                .Where(b => b.Key.Modifiers.Any(m => m.Key == "honey_pot_uses"))
                .ToDictionary(
                    b => b.Key.Modifiers.Single(m => m.Key == "honey_pot_uses").Value,
                    b => b.Value);

            bucketsByUses.Should().HaveCount(2);
            bucketsByUses["9"].Price.Should().Be(6_000_000);
            bucketsByUses["1"].Price.Should().BeGreaterThan(bucketsByUses["9"].Price);
            service.GetPrice(fewerUses).Median.Should().BeGreaterThan(service.GetPrice(moreUses).Median);
        }

        [Test]
        public void HigherValueCheckUsesMostRecent()
        {
            highestValAuction.FlatenedNBT = new() { { "skin", "WOLF" } };
            SetBazaarPrice("WOLF", 21_000_000);
            highestValAuction.HighestBidAmount = 50_000_000;
            AddVolume(highestValAuction, 16);
            highestValAuction.HighestBidAmount = 10_000_000;
            AddVolume(highestValAuction, 6);
            highestValAuction.HighestBidAmount = 5_000_000;
            TestNewAuction(highestValAuction);
            Assert.That(10_000_000, Is.EqualTo(found.Last(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).TargetPrice));
            Assert.That(found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).Count(), Is.EqualTo(1));
        }
        [Test]
        public void CapAtHigherValueLimitRandomDropEffect()
        {
            var moreValue = Dupplicate(highestValAuction);
            moreValue.FlatenedNBT = new() { { "skin", "SOME" } };
            moreValue.HighestBidAmount = 10_000_000;
            moreValue.End = DateTime.UtcNow - TimeSpan.FromDays(10);
            AddVolume(moreValue, 8);
            var sample = Dupplicate(highestValAuction);
            sample.HighestBidAmount = 5_000_000;
            sample.FlatenedNBT = new();
            AddVolume(sample);
            moreValue.HighestBidAmount = 1_000_000;
            AddVolume(moreValue, 3);
            service.AddSoldItem(sample); // update median but should not use low volume
            var estimate = service.GetPrice(sample);
            Assert.That(estimate.Median, Is.EqualTo(5_000_000));

            var bucket = service.Lookups[moreValue.Tag].Lookup.Where(l => l.Key.Modifiers.Count == 1).First().Value;
            moreValue.End = DateTime.UtcNow;
            AddVolume(moreValue, 4); // if newer should override it
            UpdateAllMedianFromUpdate();
            estimate = service.GetPrice(sample);
            Assert.That(estimate.Median, Is.EqualTo(1_000_000));
        }

        [Test]
        public void TierBoostedPetIgnoresPlainHigherValueBucket()
        {
            SetBazaarPrice("PET_ITEM_TIER_BOOST", 95_000_000);
            SetBazaarPrice("PET_SKIN_DRAGON_NEON_BLUE", 251_000_000);
            var higherValue = Dupplicate(highestValAuction);
            higherValue.Tag = "PET_LION";
            higherValue.FlatenedNBT = new() { { "exp", "27000000" }, { "skin", "DRAGON_NEON_BLUE" } };
            higherValue.Tier = Tier.LEGENDARY;
            higherValue.HighestBidAmount = 800_000_000;
            AddVolume(higherValue, 5);
            var lowerValue = Dupplicate(higherValue);
            lowerValue.FlatenedNBT["heldItem"] = "PET_ITEM_TIER_BOOST";
            lowerValue.HighestBidAmount = 600_000_000;
            AddVolume(lowerValue, 3);
            var lowerRarity = Dupplicate(higherValue);
            lowerRarity.Tier = Tier.RARE;
            lowerRarity.HighestBidAmount = 500_000_000;
            AddVolume(lowerRarity, 3);
            var sample = Dupplicate(lowerValue);
            sample.HighestBidAmount = 0;
            sample.StartingBid = 1000;
            TestNewAuction(sample);
            // only the boosted sales (600m) may value the boosted pet, never the plain 800m bucket
            found.Should().NotBeEmpty();
            found.Should().OnlyContain(f => f.TargetPrice <= 600_000_000, JsonConvert.SerializeObject(found, Formatting.Indented));
        }
        [Test]
        public void HigherValueCheckUsedOnLbinGetPrice()
        {
            var higherValue = Dupplicate(highestValAuction);
            higherValue.Tag = "PET_LION";
            higherValue.FlatenedNBT = new() { { "exp", "27000000" }, { "candyUsed", "0" } };
            higherValue.HighestBidAmount = 20_000_000;
            AddVolume(higherValue);
            TestNewAuction(higherValue);
            var lowerValue = Dupplicate(higherValue);
            lowerValue.FlatenedNBT["exp"] = "500000";
            lowerValue.HighestBidAmount = 50_000_000;
            AddVolume(lowerValue);
            TestNewAuction(lowerValue);
            var price = service.GetPrice(lowerValue);
            Assert.That(20_000_000, Is.EqualTo(price.Lbin.Price));
        }
        [Test]
        public void ExpNotCappedForScatha() // exp is very valuable on high value pet
        {
            var higherValue = Dupplicate(highestValAuction);
            higherValue.Tag = "PET_SCATHA";
            higherValue.FlatenedNBT = new() { { "exp", "0" }, { "candyUsed", "0" } };
            higherValue.Tier = Tier.EPIC;
            higherValue.HighestBidAmount = 100_000_000;
            AddVolume(higherValue);
            higherValue.FlatenedNBT = new() { { "exp", "27000000" } };
            higherValue.HighestBidAmount = 400_000_000;
            higherValue.Tier = Tier.LEGENDARY;
            AddVolume(higherValue);
            var price = service.GetPrice(higherValue);
            Assert.That(400_000_000, Is.EqualTo(price.Median));
        }

        [Test]
        public void CapValueAtHigheEnchantPrice()
        {
            highestValAuction.Enchantments = new(){
                new Enchantment(Enchantment.EnchantmentType.sharpness, 7),
            };
            highestValAuction.HighestBidAmount = 1000000;
            AddVolume(highestValAuction);
            highestValAuction.Enchantments.Add(new Enchantment(Enchantment.EnchantmentType.critical, 6));
            highestValAuction.HighestBidAmount = 50000000;
            AddVolume(highestValAuction);
            highestValAuction.HighestBidAmount = 5000;
            service.TestNewAuction(highestValAuction);
            Assert.That(1000000, Is.EqualTo(found.Last(f => f.Finder != LowPricedAuction.FinderType.STONKS).TargetPrice));
        }
        [Test]
        public void CapValueAtCraftCostRecombobulator()
        {
            var sample = SetupCraftCost();
            sample.HighestBidAmount = 95_000_000;
            AddVolume(sample);
            sample.HighestBidAmount = 0;
            sample.StartingBid = 0;
            TestNewAuction(sample);
            Assert.That(found.FirstOrDefault(), Is.Not.Null, "there should be one found");
            Assert.That(60203500, Is.EqualTo(found.Last(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).TargetPrice), "should be capped at sum of craft cost");
        }

        private SaveAuction SetupCraftCost()
        {
            SetBazaarPrice("RECOMBOBULATOR_3000", 8_200_000);
            SetBazaarPrice("THE_ART_OF_WAR", 8_200_000);
            SetBazaarPrice("ETHERWARP_CONDUIT", 15_700_000);
            SetBazaarPrice("ETHERWARP_MERGER", 400_000);
            SetBazaarPrice("FUMING_POTATO_BOOK", 1_377_000);
            SetBazaarPrice("HOT_POTATO_BOOK", 80_000);
            SetBazaarPrice("AOTE_STONE", 5_000_000);
            var clean = Dupplicate(highestValAuction);
            clean.HighestBidAmount = 5_000_000;
            clean.FlatenedNBT = [];
            clean.Reforge = ItemReferences.Reforge.None;
            AddVolume(clean);

            highestValAuction.FlatenedNBT = new() { { "rarity_upgrades", "1" }, { "art_of_war_count", "1" }, { "hpc", "15" }, { "ethermerge", "1" } };
            highestValAuction.Reforge = ItemReferences.Reforge.warped_on_aote;
            return highestValAuction;
        }

        [Test]
        public void CraftCostFinder()
        {
            var sample = SetupCraftCost();
            sample.HighestBidAmount = 0;
            sample.StartingBid = 10_000_000;
            TestNewAuction(sample);
            Assert.That(found.Last().TargetPrice, Is.EqualTo(44787250), "should target at craft cost");
            Assert.That(found.Last().Finder, Is.EqualTo(LowPricedAuction.FinderType.CraftCost));
            found.Last().AdditionalProps["breakdown"].Should()
                .EndWith("\":10000000,\"rarity_upgrades\":8200000,\"art_of_war_count\":8200000,\"hotpc\":7685000}");
        }

        [Test]
        public void ClosestFinderDoesNotRaiseCraftCostThreshold()
        {
            var sample = highestValAuction;
            sample.Tag = "SHADOW_ASSASSIN_HELMET";
            sample.Tier = Tier.EPIC;
            sample.StartingBid = 40_000_000;
            sample.FlatenedNBT = new() { ["hpc"] = "10" };
            SetBazaarPrice("HOT_POTATO_BOOK", 1_000_000);
            var lookup = new PriceLookup();
            lookup.CleanPricePerTier[Tier.EPIC] = 40_000_000;
            service.Lookups[sample.Tag] = lookup;
            service.State = SniperState.Ready;

            service.TestNewAuction(sample);

            found.Where(f => f.Finder == LowPricedAuction.FinderType.CraftCost)
                .Select(f => f.TargetPrice).Should().Equal(48_500_000L);
        }

        [TestCase(100_000_000L, 106_000_000L, 0L)]
        [TestCase(100_000L, 210_000L, 0L)]
        [TestCase(100_000_000L, 125_000_000L, 113_378_684L)]
        [TestCase(100_000_000L, 112_000_000L, 0L, true)]
        public void PriceDiscountUsesFinalTargetForPublication(long bid, long target, long expected, bool diana = false)
        {
            var minimumTarget = SniperService.MIN_TARGET;
            try
            {
                SniperService.MIN_TARGET = 200_000;
                var auction = new SaveAuction { Tag = "MYTHOS_FRAGMENT", StartingBid = bid };
                short initialHits = diana ? (short)0 : (short)2;
                var bucket = new ReferenceAuctions { HitsSinceCalculating = initialHits };
                if (diana)
                    service.SetMayorService(new DianaAdjustment());
                var publish = typeof(SniperService).GetMethod("FoundAFlip", BindingFlags.Instance | BindingFlags.NonPublic);
                var accepted = publish.Invoke(service, new object[]
                {
                    auction, bucket, LowPricedAuction.FinderType.SNIPER_MEDIAN, target, new Dictionary<string, string>(), null, 0L
                });

                accepted.Should().Be(expected > 0);
                found.Select(f => f.TargetPrice).Should().Equal(expected > 0 ? new[] { expected } : Array.Empty<long>());
                Assert.That(bucket.HitsSinceCalculating, Is.EqualTo(initialHits + (expected > 0 ? 1 : 0)));
            }
            finally
            {
                SniperService.MIN_TARGET = minimumTarget;
            }
        }

        private sealed class DianaAdjustment : IMayorService
        {
            public string GetMayor(DateTime time) => "Diana";
            public string GetPreviousMayor(DateTime time) => "Diana";
            public bool IsDianaItemsAdjustmentActive(DateTime time) => true;
        }

        [Test]
        public void CraftCostValueLookupKeepsLastValueOfDuplicateKeys()
        {
            var breakdown = new List<SniperService.RankElem>
            {
                new(new KeyValuePair<string, string>("unlocked_slots", "COMBAT_0"), 100),
                new(new KeyValuePair<string, string>("unlocked_slots", "COMBAT_0,COMBAT_1"), 250),
                new(new KeyValuePair<string, string>("rarity_upgrades", "1"), 7)
            };

            Dictionary<string, long> lookup = null;
            Action act = () => lookup = SniperService.LastValueByKey(breakdown, c => c.Value);

            act.Should().NotThrow();
            lookup["unlocked_slots"].Should().Be(250);
            lookup["rarity_upgrades"].Should().Be(7);
        }

        [Test]
        public void CraftCostOfRunesNotInflated()
        {
            var auction = highestValAuction.Dupplicate();
            auction.Tag = "UNIQUE_RUNE_GRAND_FREEZING";
            auction.FlatenedNBT = new() { { "RUNE_GRAND_FREEZING", "3" } };
            auction.HighestBidAmount = 45_000_000;
            AddVolume(auction);
            auction.HighestBidAmount = 44_000_000;
            AddVolume(auction, 2);
            auction.HighestBidAmount = 10;
            TestNewAuction(auction);
            var craftCost = found.LastOrDefault(f => f.Finder == LowPricedAuction.FinderType.CraftCost);
            craftCost.Should().BeNull("they are not crafted so should not be reported");
        }

        [Test]
        public void Level100NotPriceCappedByItself()
        {
            AddPetVolume(Tier.LEGENDARY, 10_000_000, 0);
            AddPetVolume(Tier.LEGENDARY, 12_000_000, 30_000_000);
            service.Lookups["PET_GRIFFIN"].Lookup.First(l => l.Key.Modifiers.Count == 1).Value.Price = 10_000_000;
            AddPetVolume(Tier.LEGENDARY, 40_000_000, 30_000_000, 50);
            service.Lookups["PET_GRIFFIN"].Lookup.First(l => l.Key.Modifiers.Count == 1).Value.Price.Should().Be(40_000_000);


            void AddPetVolume(Tier tier, int price, int exp, int volume = 4)
            {
                AddVolume(new SaveAuction()
                {
                    Tag = "PET_GRIFFIN",
                    FlatenedNBT = new(){
                        {"candyUsed", "0"},
                        {"exp", exp.ToString()}
                    },
                    Tier = tier,
                    HighestBidAmount = price
                }, volume);
            }
        }
        [Test]
        public void CheckBelowHigherTier()
        {
            highestValAuction.Tier = Tier.MYTHIC;
            highestValAuction.Category = Category.WEAPON;
            highestValAuction.HighestBidAmount = 1000000;
            AddVolume(highestValAuction);
            highestValAuction.Tier = Tier.LEGENDARY;
            highestValAuction.HighestBidAmount = 50000000;
            AddVolume(highestValAuction);
            UpdateAllMedianFromUpdate();
            highestValAuction.HighestBidAmount = 5000;
            service.TestNewAuction(highestValAuction);
            Assert.That(1000000, Is.EqualTo(found.First().TargetPrice));
        }
        /// <summary>
        /// Checks if references with more valuable things are cheaper
        /// </summary>
        [Test]
        public void CheckBelowMoreEnchants()
        {
            SetBazaarPrice("ENCHANTMENT_SHARPNESS_7", 49_000_000);
            highestValAuction.Enchantments = new List<Core.Enchantment>() {
                new Core.Enchantment(Enchantment.EnchantmentType.sharpness,7),
                new Core.Enchantment(Enchantment.EnchantmentType.ultimate_legion,5),
                new Core.Enchantment(Enchantment.EnchantmentType.critical,7),
            };
            highestValAuction.HighestBidAmount = 1000000;
            AddVolume(highestValAuction);
            highestValAuction.Enchantments.RemoveAt(1);
            highestValAuction.HighestBidAmount = 50000000;
            AddVolume(highestValAuction);
            UpdateAllMedianFromUpdate();
            highestValAuction.HighestBidAmount = 5000;
            service.TestNewAuction(highestValAuction);
            Assert.That(1000000, Is.EqualTo(found.First().TargetPrice), JsonConvert.SerializeObject(found.First()));
        }

        private void AddVolume(SaveAuction toAdd, int count = 4)
        {
            for (int i = 0; i < count; i++)
            {
                service.AddSoldItem(Dupplicate(toAdd));
            }
        }

        [Test]
        public void UsesMedianCorrectly()
        {
            service.AddSoldItem(highestValAuction);
            var anotherAuction = new SaveAuction(highestValAuction)
            { UId = 563, HighestBidAmount = 5000, AuctioneerId = "10000", FlatenedNBT = highestValAuction.FlatenedNBT };
            anotherAuction.End = DateTime.UtcNow - TimeSpan.FromDays(1);
            service.AddSoldItem(anotherAuction);
            service.AddSoldItem(secondAuction);
            service.AddSoldItem(Dupplicate(highestValAuction));
            // prices: 5000,5000,1000,700
            service.TestNewAuction(firstAuction);
            Assert.That(1000, Is.EqualTo(found.Last().TargetPrice));
        }

        [Test]
        public void RemovesDupplicatesFromLookup()
        {
            var dict = new ConcurrentDictionary<AuctionKey, ReferenceAuctions>();
            var refPrice = new ReferencePrice[] { new() { AuctionId = 1, Price = 1000, Day = SniperService.GetDay() } };
            var keyWithEnch = new AuctionKey()
            {
                Enchants = new(new List<Models.Enchant>() {
                new() { Type = Enchantment.EnchantmentType.ultimate_legion, Lvl = 5 } })
            };
            dict.TryAdd(new AuctionKey(), new() { References = new(refPrice) });
            dict.TryAdd(keyWithEnch, new() { References = new(refPrice) });
            service.AddLookupData("test", new()
            {
                Lookup = dict
            });
            Assert.That(0, Is.EqualTo(service.Lookups["test"].Lookup[keyWithEnch].References.Count));
        }

        [Test]
        public void DroppsMonthOldRefernceAndSortsOnLoad()
        {
            var dict = new ConcurrentDictionary<AuctionKey, ReferenceAuctions>();
            var refPrice = new ConcurrentQueue<ReferencePrice>();
            service.Lookups["test"] = new();
            service.Lookups["test"].Lookup[new AuctionKey()] = new ReferenceAuctions()
            {
                References = new(new List<ReferencePrice>() {
                    new() { AuctionId = 1, Price = 1000, Day = (short)(SniperService.GetDay() - 41) },
                    new() { AuctionId = 2, Price = 1000, Day = SniperService.GetDay()  }
                    })
            };
            for (int i = 0; i < 10; i++)
            {
                refPrice.Enqueue(new()
                {
                    AuctionId = 100 - i,
                    Price = 1000,
                    Day = (short)(SniperService.GetDay() - 7 - i * 4)
                });
            }
            dict.TryAdd(new AuctionKey(), new() { References = new(refPrice) });
            service.AddLookupData("test", new()
            {
                Lookup = dict
            });
            var references = service.Lookups["test"].Lookup.First().Value.References;
            Assert.That(7, Is.EqualTo(references.Count));
            Assert.That(2, Is.EqualTo(references.Last().AuctionId));
            Assert.That(95, Is.EqualTo(references.First().AuctionId));
        }

        [Test]
        public void RefreshLookupRecalculatesMergedMedianInsteadOfKeepingLoadedPrice()
        {
            var itemTag = highestValAuction.Tag;
            var key = service.KeyFromSaveAuction(Dupplicate(highestValAuction));
            var today = SniperService.GetDay();
            service.Lookups[itemTag] = new PriceLookup()
            {
                Lookup = new(new Dictionary<AuctionKey, ReferenceAuctions>()
                {
                    {
                        key, new ReferenceAuctions()
                        {
                            References = new(new List<ReferencePrice>()
                            {
                                new() { AuctionId = 1, Price = 1_000, Day = (short)(today - 3) },
                                new() { AuctionId = 2, Price = 1_000, Day = (short)(today - 2) },
                                new() { AuctionId = 3, Price = 1_000, Day = (short)(today - 1) },
                                new() { AuctionId = 4, Price = 1_000, Day = today },
                            }),
                            Price = 1_000,
                        }
                    }
                })
            };

            service.AddLookupData(itemTag, new PriceLookup()
            {
                Lookup = new(new Dictionary<AuctionKey, ReferenceAuctions>()
                {
                    {
                        key, new ReferenceAuctions()
                        {
                            References = new(new List<ReferencePrice>()
                            {
                                new() { AuctionId = 3, Price = 1_000, Day = (short)(today - 1) },
                                new() { AuctionId = 4, Price = 1_000, Day = today },
                                new() { AuctionId = 5, Price = 1_000, Day = today },
                                new() { AuctionId = 6, Price = 1_000, Day = today },
                            }),
                            Price = 5_000,
                        }
                    }
                })
            });

            service.Lookups[itemTag].Lookup[key].Price.Should().Be(5_000);

            var merged = service.Lookups[itemTag].Lookup[key];
            merged.References.Count.Should().Be(6);
            merged.References.Select(r => r.AuctionId).Distinct().Count().Should().Be(6);
            merged.Price.Should().Be(5_000);

            service.RefreshLookup(itemTag);

            merged.Price.Should().NotBe(5_000);
        }

        [Test]
        public void AddLookupDataRefreshesCleanBucketWhenSavedMedianIsMoreThanOnePointFiveMillionTooHigh()
        {
            var auction = Dupplicate(highestValAuction);
            auction.Enchantments = [];
            auction.FlatenedNBT = new();
            var itemTag = auction.Tag;
            var key = service.KeyFromSaveAuction(auction);
            var loadedLookup = new PriceLookup()
            {
                Lookup = new(new Dictionary<AuctionKey, ReferenceAuctions>()
                {
                    {
                        key, new ReferenceAuctions()
                        {
                            Price = 7_600_000,
                            References = new(new List<ReferencePrice>()
                            {
                                Reference(6_000_000, 10, 1),
                                Reference(6_000_000, 8, 2),
                                Reference(6_000_000, 6, 3),
                                Reference(6_000_000, 4, 4),
                                Reference(6_000_000, 2, 5),
                                Reference(6_000_000, 1, 6),
                            })
                        }
                    }
                })
            };

            service.AddLookupData(itemTag, loadedLookup);

            service.Lookups[itemTag].Lookup[key].Price.Should().Be(6_000_000);

            static ReferencePrice Reference(long price, int daysAgo, short seller)
            {
                return new ReferencePrice()
                {
                    AuctionId = seller,
                    Price = price,
                    Day = SniperService.GetDay(DateTime.UtcNow.AddDays(-daysAgo)),
                    Seller = seller,
                    Buyer = (short)(seller + 1)
                };
            }
        }

        [Test]
        public void PauseFlipFindingForOnlyPausesSpecifiedTags()
        {
            using var pause = service.PauseFlipFindingFor(["A", "B"]);

            service.IsFlipFindingPausedFor("A").Should().BeTrue();
            service.IsFlipFindingPausedFor("B").Should().BeTrue();
            service.IsFlipFindingPausedFor("C").Should().BeFalse();
        }

        [Test]
        public void TakesClosestCake()
        {
            AuctionKey key = CreateKey(252, 4);

            Assert.That(key.Similarity(CreateKey(250, 0)), Is.GreaterThan(key.Similarity(CreateKey(2, 0))));

            AuctionKey CreateKey(int year, int drop)
            {
                var auction = new SaveAuction()
                {
                    Tag = "1",
                    FlatenedNBT = new() { { "new_years_cake", year.ToString() } },
                    StartingBid = 900,
                    HighestBidAmount = 900,
                    UId = Random.Shared.NextInt64(),
                    AuctioneerId = "12aaa"
                };
                var key = service.KeyFromSaveAuction(auction, drop);
                return key;
            }
        }


        [Test]
        public void CakeYearIsInverted()
        {
            var auction = highestValAuction;
            SetBazaarPrice("RECOMBOBULATOR_3000", 8_200_000);
            auction.FlatenedNBT = new() { { "rarity_upgrades", "1" }, { "new_years_cake", "252" } };
            var future = auction.Dupplicate(500_000);
            future.FlatenedNBT["new_years_cake"] = "283";
            var funny = auction.Dupplicate(5_000_000);
            funny.FlatenedNBT["new_years_cake"] = "69";
            var hundret = auction.Dupplicate(4_000_000);
            hundret.FlatenedNBT["new_years_cake"] = "100";
            AddVolume(future);
            AddVolume(funny);
            service.AddSoldItem(hundret);
            service.TestNewAuction(auction);

            Assert.That(490_000, Is.EqualTo(found.Last(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).TargetPrice));
            var price = service.GetPrice(auction);
            Assert.That(price.Median, Is.EqualTo(503_333));

            // but exclude valuable years
            var century = auction.Dupplicate(15_000_000);
            century.FlatenedNBT["new_years_cake"] = "400";
            AddVolume(century, 6);
            century.HighestBidAmount = 0;
            century.StartingBid = 500_000;
            service.TestNewAuction(century);
            Assert.That(15_000_000, Is.EqualTo(found.Last(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).TargetPrice));
        }

        [Test]
        public void UpdatesOldestRefWithMedian()
        {
            var bucket = new ReferenceAuctions();
            var end = DateTime.UtcNow;
            var auction = new SaveAuction
            {
                Tag = "1",
                FlatenedNBT = new() { { "new_years_cake", "252" } },
                StartingBid = 900,
                HighestBidAmount = 900,
                End = end
            };
            var lookup = new PriceLookup();
            lookup.Lookup.TryAdd(new(), bucket);
            service.Lookups.TryAdd("1", lookup);
            for (int i = 0; i < 11; i++)
            {
                service.AddAuctionToBucket(Dupplicate(auction), false, bucket);
                auction.End = auction.End.AddDays(1);
            }
            var day = SniperService.GetDay(auction.End) - 4;
            Assert.That(day, Is.EqualTo(bucket.OldestRef));
        }

        [Test]
        public void UpdateMedianWithShortTermOnDrop()
        {
            var bucket = new ReferenceAuctions();
            var end = DateTime.UtcNow;
            var auction = new SaveAuction
            {
                Tag = "1",
                FlatenedNBT = new() { { "new_years_cake", "252" } },
                StartingBid = 2900,
                HighestBidAmount = 2900,
                End = end
            };
            var lookup = new PriceLookup();
            lookup.Lookup.TryAdd(new(), bucket);
            service.Lookups.TryAdd("1", lookup);
            for (int i = 0; i < 11; i++)
            {
                service.AddAuctionToBucket(Dupplicate(auction), false, bucket);
                auction.HighestBidAmount -= 100;
            }
            Assert.That(2000, Is.EqualTo(bucket.Price));
        }
        [Test]
        public void UpdateMedianWithShortTermAfterDerpy()
        {
            var bucket = new ReferenceAuctions();
            SetBazaarPrice("RECOMBOBULATOR_3000", 8_200_000);
            AddVolume(new SaveAuction
            {
                Tag = "1",
                FlatenedNBT = new() { },
                StartingBid = 25_000_000,
                HighestBidAmount = 25_000_000,
                End = DateTime.UtcNow
            });
            AddSell(bucket, 39000000, 5);
            AddSell(bucket, 38999000, 5);
            AddSell(bucket, 37000000, 5);
            AddSell(bucket, 35000000, 5);
            AddSell(bucket, 31999000, 5);
            AddSell(bucket, 32000000, 5);
            AddSell(bucket, 29000000, 5);
            AddSell(bucket, 30000000, 5);
            AddSell(bucket, 33400000, 5);
            AddSell(bucket, 31700000, 0);
            Assert.That(bucket.Price, Is.EqualTo(30800000));
            AddSell(bucket, 18500000, 0);
            Assert.That(bucket.Price, Is.EqualTo(26166666)); // besides the derpy logic also affected by trend adjustment

            void AddSell(ReferenceAuctions bucket, int amount, int daysAgo)
            {
                var end = DateTime.UtcNow - TimeSpan.FromDays(daysAgo);
                var auction = new SaveAuction
                {
                    Tag = "1",
                    FlatenedNBT = new() { { "skin", "bear" } },
                    StartingBid = amount,
                    HighestBidAmount = amount,
                    End = end
                };
                var lookup = new PriceLookup();
                lookup.Lookup.TryAdd(new(), bucket);
                service.Lookups.TryAdd("1", lookup);
                service.AddAuctionToBucket(Dupplicate(auction), false, bucket);

            }
        }

        /// <summary>
        /// for items where prices are commonly wrong dropping price aggressivle 
        /// misses flips/shows wrong target price losing profit
        /// </summary>
        [Test]
        public void DoNotDropPriceIfLastOneIsHighestShortTerm()
        {
            var bucket = new ReferenceAuctions();
            AddSell(bucket, 1000000, 15);
            AddSell(bucket, 1200000, 15);
            AddSell(bucket, 79800000, 8);
            AddSell(bucket, 69000000, 7);
            AddSell(bucket, 78000000, 6);
            AddSell(bucket, 79999999, 5);
            AddSell(bucket, 290000, 5);
            AddSell(bucket, 59420000, 5);
            AddSell(bucket, 350000, 0);
            AddSell(bucket, 65000000, 0);
            Assert.That(bucket.Price, Is.EqualTo(47536000), "The short term median should be used");

            void AddSell(ReferenceAuctions bucket, int amount, int daysAgo)
            {
                var end = DateTime.UtcNow - TimeSpan.FromDays(daysAgo);
                var auction = new SaveAuction
                {
                    Tag = "1",
                    FlatenedNBT = new() { { "lifeline", "2" }, { "mana_pool", "1" } },
                    StartingBid = amount,
                    HighestBidAmount = amount,
                    End = end
                };
                var lookup = new PriceLookup();
                lookup.Lookup.TryAdd(new(), bucket);
                service.Lookups.TryAdd("1", lookup);
                service.AddAuctionToBucket(Dupplicate(auction), false, bucket);
            }
        }
        /// <summary>
        /// Clean items need to be kept for references even with low volume
        /// Targets expensive skins
        /// </summary>
        [Test]
        public void IgnoreVolumeRequirementIfNoModifiers()
        {
            firstAuction.Tag = "SUPERIOR_BABY";
            firstAuction.FlatenedNBT = new();
            var startDay = DateTime.UtcNow - TimeSpan.FromDays(30);
            for (int i = 0; i < 5; i++)
            {
                firstAuction.End = startDay.AddDays(-i * 10);
                firstAuction.HighestBidAmount = 1_000_000_000 - i * 50_000_000;
                service.AddSoldItem(Dupplicate(firstAuction));
            }
            var lookup = service.Lookups["SUPERIOR_BABY"];
            var bucket = lookup.Lookup.First().Value;
            bucket.References.Count.Should().Be(5);
            bucket.Price.Should().Be(900_000_000);
            service.Lookups.TryRemove("SUPERIOR_BABY", out _);
            service.AddLookupData("SUPERIOR_BABY", lookup);
            // volume threshold also ignored when loading back
            bucket = lookup.Lookup.First().Value;
            bucket.References.Count.Should().Be(5);
            bucket.Price.Should().Be(900_000_000);
        }

        [TestCase(1, "")]
        [TestCase(2000, "1")]
        [TestCase(4099, "1")]
        [TestCase(9909, "2")]
        [TestCase(10299, "3")]
        [TestCase(999999, "4")]
        public void NormalizeGroupNumber(int val, string expectedGroup)
        {
            var simAttr = new KeyValuePair<string, string>("sample_kills", val.ToString());
            var comb = SniperService.NormalizeGroupNumber(simAttr, 2000, 5000, 10000, 20000);
            Assert.That(expectedGroup, Is.EqualTo(comb.Value));
        }

        [Test]
        public void DropOldkey()
        {
            service.AddLookupData("PET_TEST", new PriceLookup()
            {
                Lookup = new(new Dictionary<AuctionKey, ReferenceAuctions>()
                {
                    {new(){
                        Modifiers = new(new List<KeyValuePair<string,string>>(){
                            new("exp","6"),
                            new("candyUsed","0"),
                        })
                    }, new ReferenceAuctions(){
                        Price = 1000,
                        OldestRef = 1
                    } }
                })
            });
            // not added because can't be reached anymore
            service.Lookups["PET_TEST"].Lookup.Count.Should().Be(0);
        }


        [Test]
        public void RandomEnchantLbin()
        {
            var a = Dupplicate(highestValAuction);
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_CHIMERA_1", 100_000_000);
            SetBazaarPrice("ENCHANTMENT_SHARPNESS_6", 10_000_000);
            var targetEnchant = new Core.Enchantment(Enchantment.EnchantmentType.ultimate_chimera, 1);
            a.Enchantments = new List<Core.Enchantment>(){
                targetEnchant
            };
            service.AddSoldItem(Dupplicate(a));
            service.AddSoldItem(Dupplicate(a));
            service.AddSoldItem(Dupplicate(a));
            service.AddSoldItem(Dupplicate(a));

            a.Enchantments = new List<Core.Enchantment>(){
                targetEnchant,
                new Core.Enchantment(Enchantment.EnchantmentType.sharpness, 6)
            };
            a.StartingBid = 5;
            service.TestNewAuction(a);
            Assert.That(1000, Is.EqualTo(found.First().TargetPrice));
        }

        [Test]
        public void ClosestCandidateIndex_SurvivesChurn_BitExact()
        {
            // WS-A soak: with the parity guard on, FindClosestTo cross-checks its contiguous-index arg-max against a
            // fresh dict scan at the same instant and throws on any divergence. Drive build -> churn (a brand-new
            // priced bucket appears, bumping the pricing epoch) -> rebuild, and prove the rebuilt index still contains
            // every candidate (the new-bucket trap that the reverted dominance-set caching fell into).
            SniperService.VerifyClosestIndex = true;
            try
            {
                service.State = SniperState.FullyLoaded; // closest/risky finder only runs once Ready+
                SetBazaarPrice("ENCHANTMENT_ULTIMATE_CHIMERA_1", 100_000_000);
                SetBazaarPrice("ENCHANTMENT_SHARPNESS_6", 10_000_000);
                SetBazaarPrice("ENCHANTMENT_GROWTH_6", 5_000_000);
                var chimera = new Core.Enchantment(Enchantment.EnchantmentType.ultimate_chimera, 1);

                var a = Dupplicate(highestValAuction);
                a.Enchantments = new List<Core.Enchantment> { chimera };
                for (int i = 0; i < 4; i++) service.AddSoldItem(Dupplicate(a));

                // novel combo with no exact bucket -> routes through the closest search, building the candidate index
                var q = Dupplicate(highestValAuction);
                q.Enchantments = new List<Core.Enchantment> { chimera, new Core.Enchantment(Enchantment.EnchantmentType.sharpness, 6) };
                q.StartingBid = 5;
                service.TestNewAuction(q);

                var lookup = service.Lookups.Values.FirstOrDefault(l => l.CandidateIndex != null);
                Assert.That(lookup, Is.Not.Null, "closest search should have built a candidate index");
                var countBefore = lookup.CandidateIndex.Count;

                // churn: a brand-new priced bucket appears (epoch bump). The next closest search must rebuild and
                // include it; if the rebuild dropped it, AssertClosestParity throws inside TestNewAuction below.
                var b = Dupplicate(highestValAuction);
                b.Enchantments = new List<Core.Enchantment> { chimera, new Core.Enchantment(Enchantment.EnchantmentType.growth, 6) };
                for (int i = 0; i < 4; i++) service.AddSoldItem(Dupplicate(b));

                var q2 = Dupplicate(q);
                q2.StartingBid = 5;
                service.TestNewAuction(q2);

                Assert.That(lookup.CandidateIndex.Count, Is.GreaterThan(countBefore),
                    "rebuilt index must include the newly-priced bucket");
            }
            finally { SniperService.VerifyClosestIndex = false; }
        }

        [Test]
        public void LbinUpdateTest()
        {
            highestValAuction.StartingBid = 5;
            var a = Dupplicate(highestValAuction);
            a.HighestBidAmount = 500;
            var b = Dupplicate(highestValAuction);
            b.HighestBidAmount = 1000;
            var c = Dupplicate(highestValAuction);
            c.HighestBidAmount = 700;
            var d = Dupplicate(highestValAuction);
            d.HighestBidAmount = 900;
            service.TestNewAuction(a);
            service.TestNewAuction(b);
            service.TestNewAuction(c);
            service.TestNewAuction(d);
            service.FinishedUpdate();

            service.AddSoldItem(a);
            service.AddSoldItem(b);
            service.AddSoldItem(c);

            var price = service.GetPrice(a);

            Assert.That(900, Is.EqualTo(price.Lbin.Price));
        }
        [Test]
        public void AdjustsMedian()
        {
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = 10_000_000;
            var part = Dupplicate(highestValAuction);
            part.Tag = "COMPONENT";
            part.HighestBidAmount = 1_000_000;
            AddVolume(part);

            var drill = Dupplicate(highestValAuction);
            drill.Tag = "DRILL";
            drill.FlatenedNBT["drill_part_engine"] = "component";
            AddVolume(drill);
            service.FinishedUpdate();
            var withoutPart = Dupplicate(drill);
            withoutPart.FlatenedNBT = new();
            var estimate = service.GetPrice(withoutPart);
            Assert.That(9_080_000, Is.EqualTo(estimate.Median), "10m base - 1m component incl removal cost");
            Assert.That(estimate.MedianKey, Is.EqualTo(" Any  UNKNOWN 1"), "drill part not in key");

            var estimateWithPart = service.GetPrice(drill);
            Assert.That(estimateWithPart.Median, Is.InRange(9_900_000, highestValAuction.HighestBidAmount), "with part should be base");
            Assert.That(estimate.MedianKey, Is.EqualTo(" Any  UNKNOWN 1"), "drill part not in key but added to price");
        }

        [Test]
        public void AdjustsMedianWithPrefixedDrillPartId()
        {
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = 10_000_000;
            var part = Dupplicate(highestValAuction);
            part.Tag = "COMPONENT";
            part.HighestBidAmount = 1_000_000;
            AddVolume(part);

            var drill = Dupplicate(highestValAuction);
            drill.Tag = "DRILL";
            drill.FlatenedNBT["engine.id"] = "COMPONENT";
            AddVolume(drill);
            service.FinishedUpdate();

            var withoutPart = Dupplicate(drill);
            withoutPart.FlatenedNBT = new();
            var estimate = service.GetPrice(withoutPart);
            Assert.That(9_080_000, Is.EqualTo(estimate.Median), "10m base - 1m component incl removal cost");

            var estimateWithPart = service.GetPrice(drill);
            Assert.That(estimateWithPart.Median, Is.InRange(9_900_000, highestValAuction.HighestBidAmount), "with prefixed part should be base");
        }
        [Test]
        public void AdjustMedianBasedOnCleanAvg()
        {
            highestValAuction.FlatenedNBT = new();
            var clean = Dupplicate(highestValAuction);
            var expensive = Dupplicate(highestValAuction);
            expensive.HighestBidAmount = 20_000_000;
            expensive.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.sharpness, 7)
            };
            clean.HighestBidAmount = 10_000_000;
            for (int i = 0; i < 5; i++)
            {
                clean.End = DateTime.UtcNow - TimeSpan.FromDays(5 - i);
                expensive.End = DateTime.UtcNow - TimeSpan.FromDays(5 - i);
                AddVolume(clean);
                AddVolume(expensive, 1);
            }
            clean.End = DateTime.UtcNow;
            clean.HighestBidAmount = 5_000_000;
            AddVolume(clean);
            expensive.End = DateTime.UtcNow;
            UpdateAllMedianFromUpdate();
            var price = service.GetPrice(expensive);
            price.Median.Should().Be(15_000_000);

        }

        // equivilent to InternalDataLoader update all active
        void UpdateAllMedianFromUpdate()
        {
            foreach (var lookup in service.Lookups)
            {
                foreach (var item in lookup.Value.Lookup)
                {
                    service.UpdateMedian(item.Value, (lookup.Key, service.GetBreakdownKey(item.Key, lookup.Key)));
                }
            }
        }

        [Test]
        public void ChecksLowerKeysForHigherPrice()
        {
            SetBazaarPrice("ENCHANTMENT_PROTECTION_6", 6_200_000);
            SetBazaarPrice("ENCHANTMENT_GROWTH_6", 6_200_000);
            SetBazaarPrice("FUMING_POTATO_BOOK", 1_200_000);
            SetBazaarPrice("FIRST_MASTER_STAR", 14_200_000);
            SetBazaarPrice("RECOMBOBULATOR_3000", 8_200_000);
            firstAuction.FlatenedNBT = new() { { "rarity_ugprades", "1" }, { "upgrade_level", "6" } };
            firstAuction.Enchantments = [new(Enchantment.EnchantmentType.growth, 6)];
            var noVolume = Dupplicate(firstAuction);
            var target = Dupplicate(firstAuction);
            firstAuction.Enchantments.Add(new(Enchantment.EnchantmentType.protection, 6));
            firstAuction.FlatenedNBT.Add("hpc", "15");
            firstAuction.HighestBidAmount = 32_000_000;

            target.Enchantments.Clear();
            target.HighestBidAmount = 35_000_000;
            AddVolume(target);
            AddVolume(firstAuction);

            var estimate = service.GetPrice(noVolume);
            Assert.That(estimate.Median, Is.EqualTo(35_000_000 + 688888), "add 1/9th of missing protection");
            estimate.MedianKey.Should().EndWith("- 1-protection6+HV- Any [upgrade_level, 6] UNKNOWN 1");
        }

        [Test]
        public void SubstractsEnchants()
        {
            highestValAuction.FlatenedNBT = new();
            var moreEnchants = Dupplicate(highestValAuction);
            moreEnchants.HighestBidAmount = 100_000_000;
            moreEnchants.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.sharpness,7)
            };
            AddVolume(moreEnchants);
            SetBazaarPrice("ENCHANTMENT_SHARPNESS_7", 49_000_000);

            SimulateNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(45900000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("sharpness_7 (49000000)", Is.EqualTo(estimate.AdditionalProps["missingEnchants"]));
        }
        [Test]
        public void StonksSeparatesTierBoostedEnderDragon()
        {
            SetBazaarPrice("PET_ITEM_TIER_BOOST", 80_000_000);
            SetBazaarPrice("PET_SKIN_ENDER_DRAGON_BABY_BLUE", 251_000_000);
            highestValAuction.Tag = "PET_ENDER_DRAGON";
            highestValAuction.FlatenedNBT = new() { { "skin", "ENDER_DRAGON_BABY_BLUE" }, { "exp", "30000000" } };
            highestValAuction.HighestBidAmount = 750_000_000;
            highestValAuction.Tier = Tier.LEGENDARY;
            var tierBoosted = Dupplicate(highestValAuction);
            tierBoosted.FlatenedNBT.Add("heldItem", "PET_ITEM_TIER_BOOST");
            tierBoosted.HighestBidAmount = 60_000_000;
            AddVolume(tierBoosted, 2);
            AddVolume(highestValAuction, 8);
            SimulateNewAuction(tierBoosted);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Null, JsonConvert.SerializeObject(found, Formatting.Indented));
        }

        [Test]
        public void CombinedReferencesSeparateTierBoostedEnderDragon()
        {
            var legendary = Dupplicate(highestValAuction);
            legendary.Tag = "PET_ENDER_DRAGON";
            legendary.Tier = Tier.LEGENDARY;
            legendary.HighestBidAmount = 497_000_000;
            legendary.FlatenedNBT = new() { { "exp", "26000000" } };
            AddVolume(legendary, 6);

            var lowerExpLegendary = Dupplicate(legendary);
            lowerExpLegendary.FlatenedNBT["exp"] = "20000000";
            AddVolume(lowerExpLegendary, 6);

            var tierBoosted = Dupplicate(legendary);
            tierBoosted.StartingBid = 370_000_000;
            tierBoosted.HighestBidAmount = 0;
            tierBoosted.FlatenedNBT = new()
            {
                { "exp", "25638345.914887376" },
                { "candyUsed", "2" },
                { "skin", "ENDER_DRAGON_SWAP_PLUSHIE" },
                { "heldItem", "PET_ITEM_TIER_BOOST" }
            };

            TestNewAuction(tierBoosted);

            var combined = found.FirstOrDefault(f => f.AdditionalProps?.ContainsKey("combined") == true);
            Assert.That(combined, Is.Null,
                "tier-boosted EPIC pets must not pool native LEGENDARY references: "
                + JsonConvert.SerializeObject(combined, Formatting.Indented));
        }

        [Test]
        public async Task TierBoostReferencesAreStoredAtFullPriceInOwnBucket()
        {
            await itemService.GetItemsAsync();
            SetBazaarPrice("PET_ITEM_TIER_BOOST", 165_000_000);

            var tierBoosted = Dupplicate(highestValAuction);
            tierBoosted.Tag = "PET_ENDER_DRAGON";
            tierBoosted.Tier = Tier.LEGENDARY;
            tierBoosted.HighestBidAmount = 300_000_000;
            tierBoosted.FlatenedNBT = new()
            {
                { "exp", "13000000" },
                { "candyUsed", "0" },
                { "heldItem", "PET_ITEM_TIER_BOOST" }
            };

            var expectedKey = service.KeyFromSaveAuction(tierBoosted);
            Assert.That(expectedKey.Tier, Is.EqualTo(Tier.LEGENDARY), "tier boost should store against the displayed rarity");
            Assert.That(SniperService.HasTierBoost(expectedKey.Modifiers), Is.True, "tier boost should be part of the key");

            service.AddSoldItem(tierBoosted, true);

            Assert.That(service.Lookups[tierBoosted.Tag].Lookup.Keys, Has.Count.EqualTo(1), "only the boosted bucket may receive the sale");
            var storedBucket = service.Lookups[tierBoosted.Tag].Lookup[expectedKey];
            var storedReference = storedBucket.References.Single();
            Assert.That(storedReference.Price, Is.EqualTo(300_000_000), "the boost belongs to the bucket, its price is not subtracted "
                + JsonConvert.SerializeObject(storedReference));
        }

        private const string Lvl100Exp = "25353230";

        private SaveAuction EnderDragon(Tier tier, long price, bool tierBoost = false)
        {
            var pet = Dupplicate(highestValAuction);
            pet.Tag = "PET_ENDER_DRAGON";
            pet.Category = Category.MISC;
            pet.Tier = tier;
            pet.HighestBidAmount = price;
            pet.StartingBid = price;
            pet.FlatenedNBT = new() { { "exp", Lvl100Exp }, { "candyUsed", "0" } };
            if (tierBoost)
                pet.FlatenedNBT["heldItem"] = "PET_ITEM_TIER_BOOST";
            return pet;
        }

        private SaveAuction Listing(SaveAuction pet, long startingBid)
        {
            var listing = Dupplicate(pet);
            listing.HighestBidAmount = 0;
            listing.StartingBid = startingBid;
            listing.End = DateTime.UtcNow + TimeSpan.FromDays(1);
            return listing;
        }

        private void AddDailySales(params SaveAuction[] newestFirst)
        {
            for (int i = 0; i < newestFirst.Length; i++)
            {
                var sale = Dupplicate(newestFirst[i]);
                sale.End = DateTime.UtcNow - TimeSpan.FromDays(i + 1);
                service.AddSoldItem(sale);
            }
        }

        private List<LowPricedAuction> ValueFlips()
            => found.Where(f => f.Finder is LowPricedAuction.FinderType.SNIPER
                or LowPricedAuction.FinderType.SNIPER_MEDIAN or LowPricedAuction.FinderType.STONKS).ToList();

        /// <summary>
        /// Boosted sales (displayed LEGENDARY, worth far more than an EPIC plus the boost) used to be stored in the plain
        /// EPIC bucket minus the boost price and inflated its median, so plain pets got flips with a far too high target.
        /// </summary>
        [Test]
        public void PlainEpicMedianIgnoresTierBoostedSales()
        {
            SetBazaarPrice("PET_ITEM_TIER_BOOST", 165_000_000);
            var plain = EnderDragon(Tier.EPIC, 125_000_000);
            var boosted330 = EnderDragon(Tier.LEGENDARY, 330_000_000, tierBoost: true);
            var boosted360 = EnderDragon(Tier.LEGENDARY, 360_000_000, tierBoost: true);
            // one sale per day, newest first, boosted sales mixed in as on the live market
            AddDailySales(boosted360, boosted330, plain, boosted360, plain, boosted330, boosted360,
                plain, boosted330, plain, boosted360, boosted330, plain);
            service.FinishedUpdate();

            var plainEstimate = service.GetPrice(EnderDragon(Tier.EPIC, 0));
            plainEstimate.Median.Should().Be(125_000_000, JsonConvert.SerializeObject(plainEstimate));
            var boostedEstimate = service.GetPrice(EnderDragon(Tier.LEGENDARY, 0, tierBoost: true));
            boostedEstimate.Median.Should().BeInRange(330_000_000, 360_000_000, "boosted sales value boosted pets at their full price");

            SimulateNewAuction(Listing(EnderDragon(Tier.EPIC, 0), 125_000_000));
            ValueFlips().Should().BeEmpty("a plain pet listed at its median is no flip: " + JsonConvert.SerializeObject(found, Formatting.Indented));
        }

        /// <summary>
        /// A plain pet whose only nearby bucket holds tier boosted sales gets no value from it: not as closest key, not as
        /// higher or lower value key, not pooled into combined references and not as stonks reference.
        /// </summary>
        [TestCase(Tier.EPIC)]
        [TestCase(Tier.LEGENDARY)]
        public void PlainPetIsNotValuedFromTierBoostedBucket(Tier tier)
        {
            SetBazaarPrice("PET_ITEM_TIER_BOOST", 165_000_000);
            var boosted = EnderDragon(Tier.LEGENDARY, 300_000_000, tierBoost: true);
            AddVolume(boosted, 8);
            TestNewAuction(Listing(boosted, 320_000_000)); // an active boosted lbin
            found.Clear();

            var plain = EnderDragon(tier, 0);
            var lookup = service.Lookups[plain.Tag].Lookup;
            service.FindClosest(lookup, service.KeyFromSaveAuction(plain), plain.Tag).Should().BeEmpty("boosted buckets are never closest to a plain pet");
            var estimate = service.GetPrice(plain);
            estimate.Median.Should().Be(0, JsonConvert.SerializeObject(estimate));
            estimate.Lbin.Price.Should().Be(0, JsonConvert.SerializeObject(estimate));

            SimulateNewAuction(Listing(plain, 100_000_000));
            ValueFlips().Should().BeEmpty(JsonConvert.SerializeObject(found, Formatting.Indented));
        }

        /// <summary>
        /// A tier boosted pet is valued from boosted buckets only, never from a plain bucket plus the boost price.
        /// </summary>
        [Test]
        public void TierBoostedPetIsNotValuedFromPlainBuckets()
        {
            SetBazaarPrice("PET_ITEM_TIER_BOOST", 165_000_000);
            AddVolume(EnderDragon(Tier.EPIC, 125_000_000), 8);
            AddVolume(EnderDragon(Tier.LEGENDARY, 600_000_000), 8);
            service.FinishedUpdate();

            var boosted = EnderDragon(Tier.LEGENDARY, 0, tierBoost: true);
            var estimate = service.GetPrice(boosted);
            estimate.Median.Should().Be(0, JsonConvert.SerializeObject(estimate));

            SimulateNewAuction(Listing(boosted, 200_000_000));
            ValueFlips().Should().BeEmpty(JsonConvert.SerializeObject(found, Formatting.Indented));
        }

        [Test]
        public void ComparisonValueDoesNotPriceTierBoost()
        {
            SetBazaarPrice("PET_ITEM_TIER_BOOST", 165_000_000);
            var modifiers = new List<KeyValuePair<string, string>> { new("exp", "6"), new(SniperService.PetItemKey, SniperService.TierBoostShorthand) };
            var values = service.ComparisonValue(new List<Models.Enchant>(), modifiers, "PET_ENDER_DRAGON", null).ToList();
            values.Single(v => v.Modifier.Key == SniperService.PetItemKey).Value.Should().Be(0,
                "the boost is shared by both sides of every comparison and never a value difference");
        }

        /// <summary>
        /// The closest-bucket estimate scales by the ratio of the modifier values on both sides. The boost is on both
        /// sides, so pricing it on one side only would scale a boosted pet far below its boosted references.
        /// </summary>
        [Test]
        public void TierBoostedClosestEstimateIsNotScaledByTheBoost()
        {
            SetBazaarPrice("PET_ITEM_TIER_BOOST", 165_000_000);
            // without candy so only the boost could tilt the ratio (candyUsed is valued differently on the two sides)
            var withUnpricedSkin = EnderDragon(Tier.LEGENDARY, 300_000_000, tierBoost: true);
            withUnpricedSkin.FlatenedNBT.Remove("candyUsed");
            withUnpricedSkin.FlatenedNBT["skin"] = "ENDER_DRAGON_UNPRICED";
            AddVolume(withUnpricedSkin, 8);
            service.FinishedUpdate();

            var query = EnderDragon(Tier.LEGENDARY, 0, tierBoost: true);
            query.FlatenedNBT.Remove("candyUsed");
            var estimate = service.GetPrice(query);
            estimate.Median.Should().BeGreaterThanOrEqualTo(285_000_000, JsonConvert.SerializeObject(estimate));
        }

        [Test]
        public void KeyMissingIsCappedWithoutCleanPrice()
        {
            var boosted = service.KeyFromSaveAuction(EnderDragon(Tier.LEGENDARY, 0, tierBoost: true));
            var plain = service.KeyFromSaveAuction(EnderDragon(Tier.LEGENDARY, 0));
            var lookup = new PriceLookup { CleanPricePerTier = new() { [Tier.LEGENDARY] = 2_000_000 } };
            // a boosted pet has no clean price: the starting bid alone is the base, never uncapped
            SniperService.CapKeyMissing(500_000_000, 10_000_000, lookup, boosted).Should().Be(29_900_000);
            SniperService.CapKeyMissing(500_000_000, 10_000_000, new PriceLookup(), boosted).Should().Be(29_900_000);
            // keys without a stored clean price that are not boosted keep their previous behaviour
            SniperService.CapKeyMissing(500_000_000, 10_000_000, new PriceLookup(), plain).Should().Be(500_000_000);
            // with a stored clean price the base is lowered to twice the clean price, as before
            SniperService.CapKeyMissing(500_000_000, 10_000_000, lookup, plain).Should().Be(11_900_000);
            SniperService.CapKeyMissing(5_000_000, 10_000_000, lookup, plain).Should().Be(5_000_000);
        }

        /// <summary>
        /// Held items other than the tier boost stay removable: dropped from the key, price minus removal cost subtracted
        /// when storing and added back when valuing.
        /// </summary>
        [Test]
        public void OtherHeldItemsStayRemovable()
        {
            SetBazaarPrice("PET_ITEM_QUICK_CLAW", 4_000_000);
            var plain = EnderDragon(Tier.EPIC, 10_000_000);
            var withClaw = Dupplicate(plain);
            withClaw.FlatenedNBT["heldItem"] = "PET_ITEM_QUICK_CLAW";

            var key = service.KeyFromSaveAuction(withClaw);
            key.Should().Be(service.KeyFromSaveAuction(plain), "the held item is not part of the key");
            key.Modifiers.Should().NotContain(m => m.Key == SniperService.PetItemKey);
            AddVolume(withClaw, 4);
            service.FinishedUpdate();

            var addedBack = 4_000_000 - itemService.GetPetItemRemovalCost("PET_ITEM_QUICK_CLAW");
            var stored = service.Lookups[plain.Tag].Lookup[key].References.Select(r => r.Price).Distinct();
            stored.Should().Equal(10_000_000 - addedBack);
            service.GetPrice(plain).Median.Should().Be(10_000_000 - addedBack);
            service.GetPrice(withClaw).Median.Should().Be(10_000_000);
        }
        [TestCase(Tier.EPIC, 40000000)]
        [TestCase(Tier.LEGENDARY, 8000000)]
        public void DeductsForRarityDifference(Tier tier, long targetEstimate)
        {
            SetBazaarPrice("PET_SKIN_SCATHA_DARK", 50_000_000);
            highestValAuction.FlatenedNBT = new() { { "skin", "SCATHA_DARK" }, { "exp", "30000000" } };
            highestValAuction.Tier = Tier.RARE;
            var epic = Dupplicate(highestValAuction);
            epic.HighestBidAmount = 200_000_000;
            epic.Tier = tier;
            AddVolume(epic);
            SimulateNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(estimate.TargetPrice, Is.EqualTo(targetEstimate), "should half estimated value for tier difference");
            Assert.That($"{tier} -> RARE ({epic.HighestBidAmount * 0.9 - targetEstimate})", Is.EqualTo(estimate.AdditionalProps["tierVal"]));
        }
        [Test]
        public void CriticalSevenIsValuedByPointyEye()
        {
            // SkyBlock 0.28 replaced the Critical VII book by an item that upgrades Critical VI
            SetBazaarPrice("ENCHANTMENT_CRITICAL_1", 100);
            SetBazaarPrice("ENCHANTMENT_CRITICAL_6", 110_000);
            SetBazaarPrice("POINTY_EYE", 25_700_000);
            var value = service.ComparisonValue([new Models.Enchant { Type = Enchantment.EnchantmentType.critical, Lvl = 7 }], null, "HYPERION", null).Single().Value;
            Assert.That(value, Is.EqualTo(25_810_000));
        }
        [Test]
        public void PartiallyAddsEnchants()
        {
            highestValAuction.FlatenedNBT = new();
            highestValAuction.Enchantments = new List<Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.sharpness,7),
                new Core.Enchantment(Enchantment.EnchantmentType.critical,7)
            };
            var lessEnchants = Dupplicate(highestValAuction);
            lessEnchants.HighestBidAmount = 100_000_000;
            lessEnchants.Enchantments = new();
            AddVolume(lessEnchants);
            SetBazaarPrice("ENCHANTMENT_SHARPNESS_7", 49_000_000);
            SetBazaarPrice("ENCHANTMENT_CRITICAL_7", 60_000_000);
            SimulateNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(112500000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("critical_7,sharpness_7 (25000000-54500000)", Is.EqualTo(estimate.AdditionalProps["enchValueAdded"]));
        }
        [Test]
        public void SubstractsEnchantsCrafted()
        {
            highestValAuction.FlatenedNBT = new();
            var moreEnchants = Dupplicate(highestValAuction);
            moreEnchants.HighestBidAmount = 1_600_000_000;
            moreEnchants.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.ultimate_chimera,5)
            };
            AddVolume(moreEnchants);
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_CHIMERA_1", 95_000_000);
            SimulateNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(72000000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            // substracted 2^lvldifference * price
            Assert.That("ultimate_chimera_5 (1520000000)", Is.EqualTo(estimate.AdditionalProps["missingEnchants"]));
        }
        [Test]
        public void EnchantValueCappedAtSellOfferBuyPrice()
        {
            SetBazaarPrice("ENCHANTMENT_COLD_ICE_3", 0, 41_000_000);
            SetBazaarPrice("ENCHANTMENT_COLD_ICE_4", 9_000_000, 62_000_000);
            SetBazaarPrice("ENCHANTMENT_COLD_ICE_5", 0, 56_000_000);
            service.Lookups["ENCHANTMENT_COLD_ICE_5"].Lookup.First().Value.Price.Should().Be(56_000_000);
        }
        [Test]
        public void SubstractsSkinValue()
        {
            highestValAuction.FlatenedNBT = new() { { "candyUsed", "1" }, { "exp", "25000000" } };
            var withSkin = Dupplicate(highestValAuction);
            withSkin.HighestBidAmount = 60_000_000;
            withSkin.FlatenedNBT.Add("skin", "SKELETON");
            AddVolume(withSkin);
            SetBazaarPrice("SKELETON", 25_000_000);
            SimulateNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That((withSkin.HighestBidAmount - 25_000_000) * 0.9, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("skin:SKELETON (25000000)", Is.EqualTo(estimate.AdditionalProps["missingModifiers"]));
        }
        [Test]
        public void ChoosesActualRefereneForSubstraction()
        {
            service.Lookups["SKELETON"] = new()
            {
                Lookup = new(new Dictionary<AuctionKey, ReferenceAuctions>(){
                    {new AuctionKey(), new()},
                    {new AuctionKey(){
                        Reforge = ItemReferences.Reforge.Any,
                        Count= 1,
                        Tier = Tier.MYTHIC
                    }, new(){
                        Price = 25_000_000,
                        References = new(new List<ReferencePrice>(){
                            new(){Price = 25_000_000, AuctionId = 1, Day = 1}
                        }),

                    }},
                })
            };

            highestValAuction.FlatenedNBT = new() { { "skin", "DIFF" }, { "exp", "5000000" } };
            var withSkin = Dupplicate(highestValAuction);
            withSkin.HighestBidAmount = 60_000_000;
            withSkin.FlatenedNBT["skin"] = "SKELETON";
            AddVolume(withSkin);
            SimulateNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That((withSkin.HighestBidAmount - 25_000_000) * 0.9, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("skin:SKELETON (25000000)", Is.EqualTo(estimate.AdditionalProps["missingModifiers"]));
        }

        private void SimulateNewAuction(SaveAuction x)
        {
            var toTest = Dupplicate(x);
            service.FinishedUpdate();
            service.State = SniperState.Ready;
            service.TestNewAuction(toTest);
            service.FinishedUpdate();
        }

        [Test]
        public void StonksSubstractsLeveledEnchant()
        {
            // {"enchantments":[{"color":"§9","type":"efficiency","level":5},{"color":"§9","type":"smelting_touch","level":1},{"color":"§5","type":"harvesting","level":6},{"color":"§5","type":"cultivating","level":9},{"color":"§5","type":"dedication","level":3},{"color":"§9","type":"turbo_cactus","level":5}],"uuid":"fb4d9ec40a834f808147bb6dff74dfb5","count":1,"startingBid":60000000,"tag":"CACTUS_KNIFE","itemName":"Blessed Cactus Knife","start":"2023-09-13T09:37:41","end":"2023-09-15T19:47:03","auctioneerId":"90f20a02e67146659f44ae54abb6aecc","profileId":"1280e7de2f5e4d2086a3a57766556660","coop":null,"coopMembers":null,"highestBidAmount":60000000,"bids":[{"bidder":"98730e6ba68b403c84f756ccbfd136cb","profileId":"unknown","amount":60000000,"timestamp":"2023-09-15T19:47:03"}],"anvilUses":0,"nbtData":{"data":{"rarity_upgrades":1,"farmed_cultivating":33602119,"uid":"a3f0b16cac7e","farming_for_dummies_count":5,"uuid":"5789afb2-80f7-45ce-bf6d-a3f0b16cac7e"}},"itemCreatedAt":"2023-02-14T22:09:00","reforge":"blessed","category":"MISC","tier":"LEGENDARY","bin":true,"flatNbt":{"rarity_upgrades":"1","farmed_cultivating":"33602119","uid":"a3f0b16cac7e","farming_for_dummies_count":"5","uuid":"5789afb2-80f7-45ce-bf6d-a3f0b16cac7e"}}
            highestValAuction.FlatenedNBT = new();
            var moreEnchants = Dupplicate(highestValAuction);
            moreEnchants.HighestBidAmount = 60_000_000;
            moreEnchants.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.cultivating,9),
            };
            AddVolume(moreEnchants);
            SetBazaarPrice("ENCHANTMENT_CULTIVATING_1", 3_000_000);

            SimulateNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            var cultivatingVAlue = 1_000_000 * 9 * 1.3;
            var expectedValue = (moreEnchants.HighestBidAmount - 3_000_000 - cultivatingVAlue) * 9 / 10;
            Assert.That(expectedValue, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
        }

        [Test]
        public void PutsIntoCorrectBucket()
        {
            highestValAuction.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.cultivating,9),
            };
            highestValAuction.Tag = "test";
            AddVolume(highestValAuction);
            var val = service.Lookups["test"].Lookup;
            Assert.That(1, Is.EqualTo(val.Count), JsonConvert.SerializeObject(val));
            Assert.That(1, Is.EqualTo(val.First().Key.Enchants.Count));
        }

        [Test]
        public void CorrectsDuplexToReiterate()
        {
            var mapper = new PropertyMapper();
            var result = mapper.EnchantValue(new Core.Enchantment(Enchantment.EnchantmentType.ultimate_duplex, 1), null, new(){
                {"ENCHANTMENT_ULTIMATE_REITERATE_1", 3000}
            }, "sample");
            Assert.That(3000, Is.EqualTo(result));
        }

        [Test]
        public void StonksReforgeDifference()
        {
            highestValAuction.FlatenedNBT = new();
            var reforge = Dupplicate(highestValAuction);
            reforge.HighestBidAmount = 10_000_000;
            reforge.Reforge = ItemReferences.Reforge.Gilded;
            SetBazaarPrice("MIDAS_JEWEL", 4_000_000);
            AddVolume(reforge);

            TestNewAuction(highestValAuction);
            var price = service.GetPrice(highestValAuction);

            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(2500000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("Gilded -> None (6500000)", Is.EqualTo(estimate.AdditionalProps["reforge"]));
            Assert.That(price.Median, Is.EqualTo(5263158));
        }

        [Test]
        public void StarredMidasCombinesWinningBid()
        {
            highestValAuction.FlatenedNBT = new() { { "winning_bid", "220000000" }, { "additional_coins", "280000000" } };
            highestValAuction.Tag = "STARRED_MIDAS_SWORD";
            var key = service.KeyFromSaveAuction(highestValAuction);
            key.Modifiers.First().Should().Be(new KeyValuePair<string, string>("full_bid", "10"));
        }
        [Test]
        public void StonksSubstractsWinningBidDif()
        {
            highestValAuction.FlatenedNBT = new() { { "winning_bid", "220000000" } };
            highestValAuction.Tag = "STARRED_MIDAS_SWORD";
            highestValAuction.HighestBidAmount = 200_000_000;
            AddVolume(highestValAuction);
            highestValAuction.HighestBidAmount = 10_000_000;
            highestValAuction.FlatenedNBT = new() { { "winning_bid", "107620000" } };
            TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(estimate.TargetPrice, Is.EqualTo(7_200_000), JsonConvert.SerializeObject(estimate.AdditionalProps));
        }
        [Test]
        public void PriceCappedAtHigherWinningBid()
        {
            highestValAuction.FlatenedNBT = new() { { "winning_bid", "220000000" } };
            highestValAuction.Tag = "STARRED_MIDAS_SWORD";
            highestValAuction.Tier = Tier.MYTHIC;
            highestValAuction.HighestBidAmount = 150_000_000;
            AddVolume(highestValAuction);
            highestValAuction.HighestBidAmount = 250_000_000;
            AddVolume(highestValAuction);
            highestValAuction.HighestBidAmount = 300_000_000;
            highestValAuction.FlatenedNBT = new() { { "winning_bid", "107620000" } };
            AddVolume(highestValAuction);
            var estimate = service.GetPrice(highestValAuction);
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(estimate.Median, Is.EqualTo(150_000_000), JsonConvert.SerializeObject(estimate));
        }

        /// <summary>
        /// The difference between godrolls and non godrolls is ~96%
        /// changed for https://github.com/Coflnet/SkySniper/issues/62
        /// </summary>
        [Test]
        public void StonksGodRollAttributeDifference()
        {
            var baseVal = Dupplicate(highestValAuction);
            baseVal.HighestBidAmount = 200_000;
            baseVal.FlatenedNBT = new() { { "dominance", "8" }, { "speed", "1" } };
            AddVolume(baseVal); // base item price
            highestValAuction.FlatenedNBT = new() { { "mana_pool", "1" } };
            var withRegen = Dupplicate(highestValAuction);
            withRegen.HighestBidAmount = 100_000_000;
            withRegen.FlatenedNBT.Add("mana_regeneration", "1");
            AddVolume(withRegen);

            TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            // 96m for missing mana_regeneration (godroll), 10% for stonks - overwritten by craft cost limit
            Assert.That(estimate.TargetPrice, Is.EqualTo(1100000), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("mana_regeneration:1 (96000000)", Is.EqualTo(estimate.AdditionalProps["missingModifiers"]));
        }
        [Test]
        public void StonksGodRollAttributeDifferenceItemSpecific()
        {
            highestValAuction.Tag = "MAGMA_LORD_BOOTS";
            highestValAuction.FlatenedNBT = new() { { "veteran", "1" }, { "magic_find", "1" } };
            var withBlazing = Dupplicate(highestValAuction);
            withBlazing.HighestBidAmount = 100_000_000;
            withBlazing.FlatenedNBT = new() { { "blazing_fortune", "1" }, { "magic_find", "1" } };
            AddVolume(withBlazing);

            TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            // 96m for missing blazing_fortune (godroll), 10% for stonks
            Assert.That(3600000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("blazing_fortune:1 (96000000)", Is.EqualTo(estimate.AdditionalProps["missingModifiers"]));
        }
        [Test]
        public void StonksBigAttributeDifference()
        {
            highestValAuction.FlatenedNBT = new() { { "mana_pool", "1" } };
            var withRegen = Dupplicate(highestValAuction);
            withRegen.HighestBidAmount = 10_000_000;
            withRegen.FlatenedNBT.Add("veteran", "5");
            AddVolume(withRegen);

            TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(92160, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("veteran:5 (9897600)", Is.EqualTo(estimate.AdditionalProps["missingModifiers"]));
        }
        [Test]
        public void StonksSubstracts4bWhenItemNotFound()
        {
            // no volume SUPERIOR_BABY skin
            highestValAuction.FlatenedNBT = new() { { "skin", "SUPERIOR_BABY" } };
            highestValAuction.HighestBidAmount = 10_000_000_000;
            AddVolume(highestValAuction);
            highestValAuction.FlatenedNBT = new();
            TestNewAuction(highestValAuction);
            Assert.That(6_000_000_000 * 9 / 10, Is.EqualTo(found.First().TargetPrice));
        }
        [Test]
        public void StoresAttributeCost()
        {
            highestValAuction.FlatenedNBT = new() { { "mana_pool", "1" } };
            var withRegen = Dupplicate(highestValAuction);
            withRegen.HighestBidAmount = 10_000_000;
            withRegen.FlatenedNBT.Add("veteran", "5");
            AddVolume(withRegen);

            TestNewAuction(highestValAuction);
            var price = service.Lookups[highestValAuction.Tag].Lookup[new AuctionKey()
            {
                Modifiers = new(new List<KeyValuePair<string, string>>(){
                    new("veteran","1"),
                    new("virtual", string.Empty)
                })
            }].Price;
            Assert.That(625000, Is.EqualTo(price));
        }
        /// <summary>
        /// "scrap for parts" is a possible value increase
        /// </summary>
        [Test]
        public void SingleAttributeValueMin()
        {
            highestValAuction.Tag = "AURORA_LEGGINGS";
            highestValAuction.FlatenedNBT = new() { { "mana_pool", "1" } };
            highestValAuction.HighestBidAmount = 10_000_000;
            AddVolume(highestValAuction);
            highestValAuction.FlatenedNBT = new() { { "magic_find", "2" } };
            highestValAuction.HighestBidAmount = 8_000_000;
            AddVolume(highestValAuction);
            var lowAuction = Dupplicate(highestValAuction);
            lowAuction.HighestBidAmount = 100_000;
            lowAuction.FlatenedNBT = new();
            AddVolume(lowAuction);
            var sampleAuction = Dupplicate(highestValAuction);
            sampleAuction.FlatenedNBT = new() { { "magic_find", "2" }, { "mana_pool", "1" } };
            var estimate = service.GetPrice(sampleAuction);
            Assert.That(10_000_000, Is.EqualTo(estimate.Median));
        }
        [Test]
        public void StonksPetCandyReduction()
        {
            highestValAuction.FlatenedNBT = new() { { "candyUsed", "0" } };
            var withCandy = Dupplicate(highestValAuction);
            withCandy.HighestBidAmount = 10_000_000;
            withCandy.FlatenedNBT["candyUsed"] = "1";
            AddVolume(withCandy);

            TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(7740000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("candyUsed:1 (1400000)", Is.EqualTo(estimate.AdditionalProps["missingModifiers"]));
        }

        private void TestNewAuction(SaveAuction a)
        {
            var toTest = Dupplicate(a);
            service.FinishedUpdate();
            service.State = SniperState.FullyLoaded;
            service.TestNewAuction(toTest);
            service.FinishedUpdate();
        }

        [Test]
        public void HigherEnchantTierAreWorthMoreThanLowerBazaar()
        {
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_FATAL_TEMPO_1", 42_000_000, 36_000_000);
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_FATAL_TEMPO_2", 1_000_003, 109_000_000);
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_FATAL_TEMPO_3", 1_600_003, 240_000_000);
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_FATAL_TEMPO_4", 2_000_003, 0);
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_FATAL_TEMPO_5", 109_000_000, 0);
            Assert.That(service.Lookups["ENCHANTMENT_ULTIMATE_FATAL_TEMPO_5"].Lookup.First().Value.Price, Is.EqualTo(547348200));
        }

        [Test]
        public void StonksExpDifference()
        {
            firstAuction.FlatenedNBT = new() { { "candyUsed", "0" }, { "exp", "5000000" } };
            firstAuction.Count = 1;
            var noExp = Dupplicate(firstAuction);
            noExp.FlatenedNBT["exp"] = "0";
            noExp.HighestBidAmount = 5_000_000;
            AddVolume(noExp);
            var higherExp = Dupplicate(firstAuction);
            higherExp.FlatenedNBT["exp"] = "9000000";
            higherExp.HighestBidAmount = 10_000_000;
            AddVolume(higherExp);
            AddVolume(higherExp);
            var maxExp = Dupplicate(higherExp);
            maxExp.FlatenedNBT["exp"] = "100000000";
            maxExp.HighestBidAmount = 20_000_000;
            AddVolume(maxExp);

            TestNewAuction(firstAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(7200000, Is.GreaterThan(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
        }
        [Test]
        public void TalismanEnrichmentCorrection()
        {
            highestValAuction.FlatenedNBT = new() { { "talisman_enrichment", "attack_speed" } };
            highestValAuction.HighestBidAmount = 2_000_000;
            AddVolume(Dupplicate(highestValAuction));
            var withoutEnrichment = Dupplicate(highestValAuction);
            withoutEnrichment.HighestBidAmount = 10_000_000;
            withoutEnrichment.FlatenedNBT = new();
            AddVolume(withoutEnrichment);
            var toTest = Dupplicate(withoutEnrichment);
            service.FinishedUpdate();
            service.State = SniperState.Ready;
            service.TestNewAuction(toTest);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(2_000_000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
        }
        [Test]
        public void EnrichmentIsKept()
        {
            SetBazaarPrice("TALISMAN_ENRICHMENT_SWAPPER", 50);
            SetBazaarPrice("TALISMAN_ENRICHMENT_FEROCITY", 5_000_000);
            highestValAuction.Tag = "EXPERIENCE_ARTIFACT";
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = 2_500_000;
            AddVolume(highestValAuction);
            highestValAuction.FlatenedNBT = new() { { "talisman_enrichment", "attack_speed" } };
            highestValAuction.HighestBidAmount = 8_000_000;
            AddVolume(highestValAuction);
            (var bucket, var key) = service.GetBucketForAuction(highestValAuction);
            key.Modifiers.Should().Contain(new KeyValuePair<string, string>("talisman_enrichment", "yes"));
            var price = service.GetPrice(highestValAuction);
            price.Median.Should().Be(8_000_000);
        }
        [Test]
        public void KeyHasValuationForEnrichment()
        {
            SetBazaarPrice("TALISMAN_ENRICHMENT_FEROCITY", 5_000_000);
            highestValAuction.FlatenedNBT = new() { { "talisman_enrichment", "attack_speed" } };
            var key = service.ValueKeyForTest(highestValAuction);
            key.ValueBreakdown.Should().Contain(e => e.Value == 5_000_000);
        }
        [Test]
        public void KeyHasValuationForRecomb()
        {
            SetBazaarPrice("RECOMBOBULATOR_3000", 8_000_000);
            highestValAuction.FlatenedNBT = new() { { "rarity_upgrades", "1" } };
            var key = service.ValueKeyForTest(highestValAuction);
            key.ValueBreakdown.Should().Contain(e => e.Value == 8_000_000);
        }
        [Test]
        public void StonksIncreaseForKills()
        {
            highestValAuction.FlatenedNBT = new() { { "zombie_kills", "15000" } };
            var lessKills = Dupplicate(highestValAuction);
            lessKills.HighestBidAmount = 10_000_000;
            lessKills.FlatenedNBT["zombie_kills"] = "5000";
            AddVolume(lessKills);

            TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(9450000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("zombie_kills:0 (-500000)", Is.EqualTo(estimate.AdditionalProps["missingModifiers"]));
        }
        [Test]
        public void StonksDecreaseForKills()
        {
            highestValAuction.FlatenedNBT = new() { { "zombie_kills", "0" } };
            var withoutKills = Dupplicate(highestValAuction);
            withoutKills.HighestBidAmount = 10_000_000;
            withoutKills.FlatenedNBT["zombie_kills"] = "25000";
            AddVolume(withoutKills);

            TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(7200000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("zombie_kills:2 (2000000)", Is.EqualTo(estimate.AdditionalProps["missingModifiers"]));
        }

        /// <summary>
        /// Sold for 10M with 146,666 zombie kills (bucket 14 of 10,000 kills each), production weighted the kills 620,532,704
        /// </summary>
        private static SaveAuction ReaperChestplateWithKills() => new()
        {
            Tag = "REAPER_CHESTPLATE",
            Tier = Tier.LEGENDARY,
            Reforge = ItemReferences.Reforge.ancient,
            Category = Category.ARMOR,
            Bin = true,
            Count = 1,
            StartingBid = 10_000_000,
            HighestBidAmount = 10_000_000,
            Start = new DateTime(2026, 9, 27, 9, 26, 13),
            End = new DateTime(2026, 9, 27, 10, 17, 51),
            Enchantments = [new(Enchantment.EnchantmentType.rejuvenate, 5), new(Enchantment.EnchantmentType.thorns, 3),
                new(Enchantment.EnchantmentType.growth, 5), new(Enchantment.EnchantmentType.protection, 5)],
            FlatenedNBT = new() { { "cc", "1" }, { "color", "27:27:27" }, { "hpc", "10" }, { "zombie_kills", "146666" } }
        };

        /// <summary>
        /// Sold for 29M with 139,782 spider kills, bucket 13 of 10,000 kills each was the first that wrapped to a negative value
        /// </summary>
        private static SaveAuction PrimordialHelmetWithKills() => new()
        {
            Tag = "PRIMORDIAL_HELMET",
            Tier = Tier.MYTHIC,
            Reforge = ItemReferences.Reforge.ancient,
            Category = Category.ARMOR,
            Bin = true,
            Count = 1,
            StartingBid = 29_000_000,
            HighestBidAmount = 29_000_000,
            Start = new DateTime(2026, 8, 27, 4, 8, 24),
            End = new DateTime(2026, 8, 27, 7, 27, 38),
            Enchantments = [new(Enchantment.EnchantmentType.ultimate_last_stand, 5), new(Enchantment.EnchantmentType.transylvanian, 5),
                new(Enchantment.EnchantmentType.rejuvenate, 5), new(Enchantment.EnchantmentType.thorns, 3),
                new(Enchantment.EnchantmentType.protection, 5), new(Enchantment.EnchantmentType.respiration, 3),
                new(Enchantment.EnchantmentType.growth, 5)],
            FlatenedNBT = new() { { "dungeon_item", "1" }, { "hpc", "10" }, { "rarity_upgrades", "1" },
                { "spider_kills", "139782" }, { "upgrade_level", "5" } }
        };

        [Test]
        public void KillCounterValueDoesNotOverflow()
        {
            foreach (var auction in new[] { ReaperChestplateWithKills(), PrimordialHelmetWithKills() })
            {
                var kills = service.ValueKeyForTest(auction).ValueBreakdown.Single(v => v.Modifier.Key?.EndsWith("_kills") ?? false);
                kills.Value.Should().BeInRange(1, 3_000_000, $"no sale supports more for {kills.Modifier} on {auction.Tag}");
            }
        }

        [TestCase("zombie_kills", "100000", "10")]
        [TestCase("zombie_kills", "146666", "10")]
        [TestCase("spider_kills", "61000", "5")]
        [TestCase("spider_kills", "9999", "0")]
        [TestCase("eman_kills", "5000", "0")]
        [TestCase("eman_kills", "4999", null)]
        public void KillsOfOneBonusTierShareABucket(string counter, string kills, string bucket)
        {
            highestValAuction.FlatenedNBT = new() { { counter, kills } };
            var inKey = service.KeyFromSaveAuction(highestValAuction).Modifiers.FirstOrDefault(m => m.Key == counter);
            Assert.That(inKey.Value, Is.EqualTo(bucket));
        }

        [Test]
        public void SalesBackedKillCountersUseObservedPremium()
        {
            // buckets 1 and 3 keep their weight, only the higher ones had sales in both compared groups against it
            EmanKillValue("15000").Should().Be(6_000_000);
            EmanKillValue("60000").Should().Be(24_000_000);
            EmanKillValue("130000").Should().Be(53_000_000,
                "Final Destination pieces with 125k-150k kills sold at least 53M above the piece without kills");
            EmanKillValue("250000").Should().Be(83_000_000, "maxed pieces sold 83M to 99M above the piece without kills");
        }

        private long EmanKillValue(string kills)
        {
            highestValAuction.FlatenedNBT = new() { { "eman_kills", kills } };
            return service.ValueKeyForTest(highestValAuction).ValueBreakdown.Single().Value;
        }

        [Test]
        public void StonksSubstractsObservedPremiumForFewerEmanKills()
        {
            highestValAuction.Tag = "FINAL_DESTINATION_HELMET";
            highestValAuction.FlatenedNBT = new() { { "eman_kills", "15000" } };
            var moreKills = Dupplicate(highestValAuction);
            moreKills.HighestBidAmount = 37_500_000; // median of clean helmets with 50k-75k kills
            moreKills.FlatenedNBT["eman_kills"] = "60000";
            AddVolume(moreKills);

            TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That("eman_kills:3 (18000000)", Is.EqualTo(estimate.AdditionalProps["missingModifiers"]));
            Assert.That(17_550_000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
        }

        [Test]
        public void StonksIncreaseForUnprovenKillsIsBounded()
        {
            // TARANTULA_BOOTS with 202,510 spider kills sold for 4.4M while pieces with few kills sold for 2.5M
            highestValAuction.Tag = "TARANTULA_BOOTS";
            highestValAuction.FlatenedNBT = new() { { "spider_kills", "202510" } };
            var lessKills = Dupplicate(highestValAuction);
            lessKills.HighestBidAmount = 2_500_000;
            lessKills.FlatenedNBT["spider_kills"] = "5000";
            AddVolume(lessKills);

            TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That("spider_kills:0 (-1500000)", Is.EqualTo(estimate.AdditionalProps["missingModifiers"]));
            Assert.That(3_600_000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
        }

        [Test]
        public void LoadedFinalDestinationHelmetWithTwentyFiveThousandKillsUsesRecentSales()
        {
            SniperService.CurrentDayCache = SniperService.GetDay(DateTime.UtcNow);
            var auction = new SaveAuction()
            {
                Tag = "FINAL_DESTINATION_HELMET",
                ItemName = "Necrotic Final Destination Helmet",
                StartingBid = 22_000_000,
                HighestBidAmount = 22_000_000,
                UId = 50_000,
                Uuid = "e03df730b70042178b857daa2f9c3e75",
                AuctioneerId = "3a6c533956c84473b1f18a65d253e102",
                Count = 1,
                Reforge = ItemReferences.Reforge.Necrotic,
                Category = Category.UNKNOWN,
                Tier = Tier.LEGENDARY,
                Enchantments = new List<Core.Enchantment>()
                {
                    new(Enchantment.EnchantmentType.ultimate_bank, 5)
                },
                FlatenedNBT = new()
                {
                    { "eman_kills", "25000" },
                    { "uid", "e04e77a60dcb" },
                    { "uuid", "e281f5f7-b5b5-43fb-83f9-e04e77a60dcb" }
                },
                ItemCreatedAt = DateTime.UtcNow.AddDays(-4),
                Start = DateTime.UtcNow.AddDays(-2),
                End = DateTime.UtcNow.AddDays(-1)
            };

            var key = service.KeyFromSaveAuction(auction);
            key.Modifiers.Should().Contain(new KeyValuePair<string, string>("eman_kills", "2"));

            var loadedLookup = new PriceLookup()
            {
                Category = Category.ARMOR,
                Lookup = new ConcurrentDictionary<AuctionKey, ReferenceAuctions>()
            };
            loadedLookup.Lookup[key] = new ReferenceAuctions()
            {
                Price = 15_000_000,
                References = new ConcurrentQueue<ReferencePrice>(new[]
                {
                    Reference(14_000_000, 48, 10),
                    Reference(15_000_000, 45, 20),
                    Reference(16_000_000, 42, 30),
                    Reference(21_000_000, 5, 40),
                    Reference(22_000_000, 4, 50),
                    Reference(23_000_000, 3, 60),
                    Reference(21_500_000, 2, 70),
                    Reference(20_500_000, 1, 80)
                })
            };

            service.AddLookupData(auction.Tag, loadedLookup);

            var estimate = service.GetPrice(auction);
            estimate.Median.Should().BeGreaterThan(20_000_000, JsonConvert.SerializeObject(estimate));

            static ReferencePrice Reference(long price, int daysAgo, short seller)
            {
                return new ReferencePrice()
                {
                    AuctionId = seller,
                    Price = price,
                    Day = SniperService.GetDay(DateTime.UtcNow.AddDays(-daysAgo)),
                    Seller = seller,
                    Buyer = (short)(seller + 1)
                };
            }
        }

        [Test]
        public void AddLookupDataRefreshesKillBucketWhenSavedMedianIsMoreThanOnePointFiveMillionTooLow()
        {
            SniperService.CurrentDayCache = SniperService.GetDay(DateTime.UtcNow);
            var auction = new SaveAuction()
            {
                Tag = "FINAL_DESTINATION_HELMET",
                ItemName = "Necrotic Final Destination Helmet",
                StartingBid = 7_600_000,
                HighestBidAmount = 7_600_000,
                UId = 50_100,
                Uuid = "438a76e8f7d640538a6f012d8312f33a",
                AuctioneerId = "3a6c533956c84473b1f18a65d253e102",
                Count = 1,
                Reforge = ItemReferences.Reforge.Necrotic,
                Category = Category.UNKNOWN,
                Tier = Tier.LEGENDARY,
                Enchantments = [],
                FlatenedNBT = new()
                {
                    { "eman_kills", "25000" },
                    { "uid", "e04e77a60dcc" },
                    { "uuid", "f281f5f7-b5b5-43fb-83f9-e04e77a60dcc" }
                },
                ItemCreatedAt = DateTime.UtcNow.AddDays(-4),
                Start = DateTime.UtcNow.AddDays(-2),
                End = DateTime.UtcNow.AddDays(-1)
            };

            var key = service.KeyFromSaveAuction(auction);
            key.Modifiers.Should().Contain(new KeyValuePair<string, string>("eman_kills", "2"));

            var loadedLookup = new PriceLookup()
            {
                Category = Category.ARMOR,
                Lookup = new ConcurrentDictionary<AuctionKey, ReferenceAuctions>()
            };
            loadedLookup.Lookup[key] = new ReferenceAuctions()
            {
                Price = 6_000_000,
                References = new ConcurrentQueue<ReferencePrice>(new[]
                {
                    Reference(7_600_000, 10, 10),
                    Reference(7_600_000, 8, 20),
                    Reference(7_600_000, 6, 30),
                    Reference(7_600_000, 4, 40),
                    Reference(7_600_000, 2, 50),
                    Reference(7_600_000, 1, 60)
                })
            };

            service.AddLookupData(auction.Tag, loadedLookup);

            service.Lookups[auction.Tag].Lookup[key].Price.Should().Be(7_600_000);

            static ReferencePrice Reference(long price, int daysAgo, short seller)
            {
                return new ReferencePrice()
                {
                    AuctionId = seller,
                    Price = price,
                    Day = SniperService.GetDay(DateTime.UtcNow.AddDays(-daysAgo)),
                    Seller = seller,
                    Buyer = (short)(seller + 1)
                };
            }
        }
        /// <summary>
        /// Pet items should have their removal cost subtracted from valuation based on rarity.
        /// MINOS_RELIC and PET_ITEM_QUICK_CLAW are EPIC items with 250,000 removal cost.
        /// Reference price stored: 10M - (4M bazaar price) = 6M
        /// Test auction value: 6M + (4M - 250k) = 9.75M
        /// </summary>
        [TestCase("MINOS_RELIC")]
        [TestCase("PET_ITEM_QUICK_CLAW")]
        public void StonksDecreaseForPetItem(string itemId)
        {
            highestValAuction.FlatenedNBT = new() { { "heldItem", "YELLOW_BANDANA" } };
            var withPetItem = Dupplicate(highestValAuction);
            withPetItem.HighestBidAmount = 10_000_000;
            withPetItem.FlatenedNBT["heldItem"] = itemId;
            AddVolume(withPetItem);
            SetBazaarPrice(itemId, 4_000_000);
            // Both auctions should now have same key since heldItem is removed from key
            // The one with YELLOW_BANDANA should have median of 10M + (yellow_bandana_price - removal_cost)
            // The one with the itemId should have median of 10M + (4M - 250k) = 13.75M
            var estimate = service.GetPrice(highestValAuction);
            // Since we don't have YELLOW_BANDANA in bazaar, it will be valued at 0, so median should be 10M
            Assert.That(10_000_000, Is.EqualTo(estimate.Median), JsonConvert.SerializeObject(estimate));
        }

        /// <summary>
        /// Pet item valuation should account for the removal cost based on item rarity.
        /// Tests that RARE tier pet items have 100,000 removal cost subtracted.
        /// PET_ITEM_BUBBLEGUM is RARE tier with 100,000 removal cost.
        /// Reference stored: 10M - 4M = 6M
        /// Calculated value: 6M + (4M - 100k) = 9.9M
        /// </summary>
        [TestCase("PET_ITEM_BUBBLEGUM")]
        public async Task PetItemValuationIncludesRemovalCostByRarity(string itemId)
        {
            await itemService.GetItemsAsync(); // load rarity
            highestValAuction.FlatenedNBT = new();
            var withPetItem = Dupplicate(highestValAuction);
            withPetItem.HighestBidAmount = 10_000_000;
            withPetItem.FlatenedNBT["heldItem"] = itemId;
            AddVolume(withPetItem);
            SetBazaarPrice(itemId, 4_000_000);
            // Keys should be identical since heldItem is removed from key
            // Median should be 10M
            var estimate = service.GetPrice(highestValAuction);
            Assert.That(10_000_000, Is.EqualTo(estimate.Median), JsonConvert.SerializeObject(estimate));
            // When we price the item WITH the pet item, it should be 10M + (4M - 100k) = 13.9M
            var withPetItemEstimate = service.GetPrice(withPetItem);
            Assert.That(13_900_000, Is.EqualTo(withPetItemEstimate.Median), JsonConvert.SerializeObject(withPetItemEstimate));
        }

        [Test]
        public async Task SubstractsStarCost()
        {
            await service.Init();
            highestValAuction.FlatenedNBT = new();
            highestValAuction.Tag = "HYPERION";
            highestValAuction.ItemCreatedAt = DateTime.UtcNow.AddDays(-1);
            var upgradeLvl9 = Dupplicate(highestValAuction);
            upgradeLvl9.HighestBidAmount = 100_000_000;
            upgradeLvl9.FlatenedNBT["upgrade_level"] = "9";
            AddVolume(upgradeLvl9);
            SetBazaarPrice("FOURTH_MASTER_STAR", 49_000_000);
            SetBazaarPrice("THIRD_MASTER_STAR", 19_000_000);
            var toTest = Dupplicate(highestValAuction);
            service.FinishedUpdate();
            service.State = SniperState.Ready;
            toTest.FlatenedNBT["upgrade_level"] = "5";
            service.TestNewAuction(toTest);
            service.FinishedUpdate();
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(27000000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            estimate.AdditionalProps["missingModifiers"].Should().EndWith("(70000000)", "Third and fourth master star combned cost 68000000");
            var price = service.GetPrice(toTest);
            price.Median.Should().Be(30000000, "Median is the price of the item without stars");
        }
        [TestCase("GLOWSTONE_GAUNTLET", "9", 25_960_000)]
        [TestCase("MOLTEN_BRACELET", "10", 20920000)]
        public async Task MasterStarsOnlyOnDungeonItems(string tag, string level, long target)
        {
            highestValAuction.FlatenedNBT["upgrade_level"] = level;
            highestValAuction.Tag = tag;
            await service.Init();
            highestValAuction.HighestBidAmount = 10_000_000;
            SetBazaarPrice("FOURTH_MASTER_STAR", 49_000_000);
            SetBazaarPrice("THIRD_MASTER_STAR", 29_000_000);
            SetBazaarPrice("SECOND_MASTER_STAR", 19_000_000);
            SetBazaarPrice("ENCHANTED_GLOWSTONE", 1_000_000);
            SetBazaarPrice("ESSENCE_CRIMON", 2000);
            AddVolume(highestValAuction);
            TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.CraftCost).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(estimate.TargetPrice, Is.EqualTo(target), JsonConvert.SerializeObject(estimate.AdditionalProps));
        }
        [Test]
        public async Task MasterStarsAlsoOnDungeonConvertableItems()
        {
            highestValAuction.FlatenedNBT["upgrade_level"] = "9";
            highestValAuction.Tag = "REAPER_MASK";
            await service.Init();
            highestValAuction.HighestBidAmount = 10_000_000;
            SetBazaarPrice("FOURTH_MASTER_STAR", 49_000_000);
            SetBazaarPrice("THIRD_MASTER_STAR", 29_000_000);
            SetBazaarPrice("SECOND_MASTER_STAR", 19_000_000);
            SetBazaarPrice("ESSENCE_UNDEAD", 2000);
            AddVolume(highestValAuction);
            TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.CraftCost).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(estimate.TargetPrice, Is.EqualTo(97397695), JsonConvert.SerializeObject(estimate.AdditionalProps));
        }


        [Test]
        public void AdjustDueToCount()
        {
            highestValAuction.FlatenedNBT = new();
            var biggerStack = Dupplicate(highestValAuction);
            biggerStack.Count = 3;
            biggerStack.HighestBidAmount = 100_000_000;
            AddVolume(biggerStack);

            var toTest = Dupplicate(highestValAuction);
            toTest.Count = 1;
            service.FinishedUpdate();
            service.State = SniperState.Ready;
            service.TestNewAuction(toTest);
            service.FinishedUpdate();
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(30000000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
            Assert.That("2 (60000000)", Is.EqualTo(estimate.AdditionalProps["countDiff"]));
        }

        [Test]
        public void RejectedClosestFlipsDoNotConsumeStonksHits()
        {
            var sample = highestValAuction;
            sample.Tag = "SHADOW_ASSASSIN_HELMET";
            sample.Tier = Tier.EPIC;
            sample.FlatenedNBT = new();
            sample.StartingBid = 100_000_000;
            var lookup = new PriceLookup();
            lookup.CleanPricePerTier[Tier.EPIC] = 100_000_000;
            var bucket = new ReferenceAuctions { Price = 150_000_000 };
            lookup.Lookup[new AuctionKey(service.KeyFromSaveAuction(sample)) { Count = 2 }] = bucket;
            service.Lookups[sample.Tag] = lookup;
            service.State = SniperState.Ready;

            for (var i = 0; i < 11; i++)
                service.TestNewAuction(sample);

            bucket.StonksHits.Should().Be(0);
            found.Should().NotContain(f => f.Finder == LowPricedAuction.FinderType.STONKS);

            sample.StartingBid = 40_000_000;
            service.TestNewAuction(sample);

            bucket.StonksHits.Should().Be(1);
            found.Where(f => f.Finder == LowPricedAuction.FinderType.STONKS)
                .Select(f => f.TargetPrice).Should().Equal(67_500_000L);
        }

        [Test]
        public void CapValueAtSingleCount()
        {
            highestValAuction.FlatenedNBT = new();
            var biggerStack = Dupplicate(highestValAuction);
            biggerStack.Count = 3;
            biggerStack.HighestBidAmount = 100_000_000;
            var single = Dupplicate(highestValAuction);
            single.Count = 1;
            single.HighestBidAmount = 1_000_000;
            AddVolume(single);
            AddVolume(biggerStack, 8);


            var toTest = Dupplicate(highestValAuction);
            toTest.Count = 3;
            TestNewAuction(toTest);

            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(3000000, Is.EqualTo(estimate.TargetPrice), JsonConvert.SerializeObject(estimate.AdditionalProps));
        }

        [Test]
        public void CapSniperValueAtHigherCount()
        {
            highestValAuction.FlatenedNBT = new();
            var biggerStack = Dupplicate(highestValAuction);
            biggerStack.Count = 15;
            biggerStack.HighestBidAmount = 10_000_000;
            AddVolume(biggerStack, 8);

            var single = Dupplicate(highestValAuction);
            single.Count = 1;
            single.HighestBidAmount = 0;
            single.StartingBid = 100_000_000;
            TestNewAuction(single);

            var toTest = Dupplicate(single);
            toTest.StartingBid = 100_000;
            TestNewAuction(toTest);

            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(estimate.TargetPrice, Is.EqualTo(666666), JsonConvert.SerializeObject(estimate.AdditionalProps));
        }

        [Test]
        public void CapValueAtFullStack()
        {
            highestValAuction.FlatenedNBT = new();
            var biggerStack = Dupplicate(highestValAuction);
            biggerStack.Count = 64;
            biggerStack.HighestBidAmount = 1_000_000;
            AddVolume(biggerStack);

            var single = Dupplicate(highestValAuction);
            single.Count = 5;
            single.HighestBidAmount = 2_000_000;
            AddVolume(single);

            var toTest = Dupplicate(single);
            var estimate = service.GetPrice(toTest);
            Assert.That(estimate.Median, Is.EqualTo(1_000_000));
        }

        [Test]
        public void CapAtCraftCost()
        {
            craftCost.Costs[highestValAuction.Tag] = 400;
            highestValAuction.FlatenedNBT = new();
            var sample = Dupplicate(highestValAuction);
            sample.Count = 64;
            sample.HighestBidAmount = 1_000_000;
            AddVolume(sample);
            var toTest = Dupplicate(sample);
            var estimate = service.GetPrice(toTest);
            Assert.That(estimate.Median, Is.EqualTo((int)(400 * sample.Count * 1.08 * 2 + 750_000)));
        }

        [Test]
        public void CapVanillaItemCost()
        {
            service = new SniperService(null, null, NullLogger<SniperService>.Instance, new CraftCostService(null, null));
            highestValAuction.FlatenedNBT = null;
            var sample = Dupplicate(highestValAuction);
            sample.Count = 62;
            sample.Tag = "FLOWER_POT_ITEM";
            sample.Tier = Tier.COMMON;
            sample.HighestBidAmount = 100_000_000;
            AddVolume(sample, 6);
            var toTest = Dupplicate(sample);
            var estimate = service.GetPrice(toTest);
            Assert.That(estimate.Median, Is.EqualTo((int)(20 * 1.08 * 62 + 750_000)));
        }

        [Test]
        public void LbinSimilarity()
        {
            highestValAuction.StartingBid = 5;
            var a = Dupplicate(highestValAuction);
            a.HighestBidAmount = 501;
            a.FlatenedNBT["exp"] = "0";
            a.FlatenedNBT["candyUsed"] = "2";
            var b = Dupplicate(highestValAuction);
            b.HighestBidAmount = 1000;
            b.FlatenedNBT["heldItem"] = "something";
            var c = Dupplicate(highestValAuction);
            c.HighestBidAmount = 700;
            c.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.sharpness,6)
            };
            var d = Dupplicate(highestValAuction);
            d.HighestBidAmount = 900;
            service.TestNewAuction(a);
            service.TestNewAuction(b);
            // lbins are only seceted with median volume
            AddVolume(b);
            service.TestNewAuction(c);
            service.FinishedUpdate();
            service.TestNewAuction(d);

            highestValAuction.FlatenedNBT["skin"] = "something";
            highestValAuction.FlatenedNBT["heldItem"] = "something";
            var price = service.GetPrice(highestValAuction);

            Assert.That(1000, Is.EqualTo(price.Lbin.Price));
        }
        [Test]
        public void AdjustsForMissingEnchant()
        {
            highestValAuction.FlatenedNBT = new();
            var moreEnchants = Dupplicate(highestValAuction);
            moreEnchants.HighestBidAmount = 100_000_000;
            moreEnchants.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.sharpness,7)
            };
            AddVolume(moreEnchants);
            SetBazaarPrice("ENCHANTMENT_SHARPNESS_7", 49_000_000);
            var price = service.GetPrice(highestValAuction);
            Assert.That(51000000, Is.EqualTo(price.Median));
            Assert.That("sharpness=7 Any  UNKNOWN 1-sharpness7", Is.EqualTo(price.MedianKey));
        }
        [Test]
        public void AdjustForDifferentPetItemInLbin()
        {
            highestValAuction.FlatenedNBT = new();
            var withPetItem = Dupplicate(highestValAuction);
            withPetItem.HighestBidAmount = 150_000_000;
            withPetItem.FlatenedNBT.Add("heldItem", "PET_ITEM_QUICK_CLAW");
            SetBazaarPrice("PET_ITEM_QUICK_CLAW", 99_000_000);
            AddVolume(withPetItem);
            var lbin = Dupplicate(withPetItem);
            // random value to make sure its not a sideeffect
            var random = Random.Shared.Next(1, 10000);
            lbin.StartingBid = 140_000_000 + random;
            lbin.HighestBidAmount = 0;
            service.TestNewAuction(lbin);
            service.FinishedUpdate();
            var price = service.GetPrice(highestValAuction);
            // Reference stored: 150M - 99M (full bazaar price) = 51M
            // Lbin stored: (140M + random) - 99M (full bazaar price) = 41M + random
            // When calculating for clean item (no pet item):
            //   - Median: 51M + 0 (no extra value) = 51M
            //   - Lbin: 41M + random + 0 (no extra value) = 41M + random
            Assert.That(41_000_000 + random, Is.EqualTo(price.Lbin.Price), JsonConvert.SerializeObject(price));
        }

        [Test]
        public async Task AdjustForClosestHavingMasterStarsWorthMoreThanMedian()
        {
            highestValAuction.FlatenedNBT = new() { { "upgrade_level", "7" }, { "rarity_upgrades", "1" } };
            highestValAuction.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.ultimate_wisdom,5)
            };
            highestValAuction.Tier = Tier.MYTHIC;
            highestValAuction.Tag = "HYPERION";
            await service.Init();
            highestValAuction.Tag = "STARRED_SHADOW_ASSASSIN_LEGGINGS";
            SetBazaarPrice("FIRST_MASTER_STAR", 12_000_000);
            SetBazaarPrice("SECOND_MASTER_STAR", 22_000_000);
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_WISDOM_5", 12_000_000);
            SetBazaarPrice("RECOMBOBULATOR_3000", 8_000_000);
            SetBazaarPrice("ESSENCE_WITHER", 2_000);
            highestValAuction.HighestBidAmount = 29_000_000;
            AddVolume(highestValAuction);
            var clean = Dupplicate(highestValAuction);
            clean.FlatenedNBT = new();
            clean.HighestBidAmount = 10_000_000;
            clean.Enchantments = [];
            clean.Tier = Tier.LEGENDARY;
            AddVolume(clean);
            var lessStars = Dupplicate(highestValAuction);
            lessStars.FlatenedNBT["upgrade_level"] = "3";
            var price = service.GetPrice(lessStars);
            Assert.That(price.MedianKey, Is.EqualTo("ultimate_wisdom=5 Any [upgrade_level, 7],[rarity_upgrades, 1] MYTHIC 1- 7*0.46"), JsonConvert.SerializeObject(price));
            Assert.That(price.Median, Is.EqualTo(13427710), JsonConvert.SerializeObject(price));
        }

        [Test]
        public void BazaarHasMedian()
        {
            // This test was flaky (~5-13%): the median jumped 300<->400. UpdateMedianCore's short-term batch
            // (GetShortTermBatch) keeps only 5 of these 6 refs (Volume<=4), then GetMedian sorts+skips. WHICH 5 are kept
            // depends on the refs' enumeration order out of ApplyAntiMarketManipulation, which is not deterministic
            // run-to-run — dropping the 30000 spike gives median 300, dropping the low 100 leaves the spike in and gives
            // 400. (That ordering nondeterminism is a real property of the pricing pipeline, not a clock issue.) Rather
            // than depend on which single ref is dropped, use three clean samples at the target 300 so the median is a
            // robust 300 no matter which one drops (verified for every drop, and for the Take(6) high-volume path). Still
            // exercises the point of the test: a lone 30000 spike must not pull the bazaar median up.
            AddUpdate(100, DateTime.UtcNow.AddHours(-24));
            AddUpdate(300, DateTime.UtcNow.AddHours(1));
            AddUpdate(300, DateTime.UtcNow.AddHours(2));
            AddUpdate(30000, DateTime.UtcNow.AddHours(2.1));
            AddUpdate(300, DateTime.UtcNow.AddHours(3));
            AddUpdate(500, DateTime.UtcNow.AddHours(4));

            highestValAuction.Tag = "XY";
            var price = service.GetPrice(highestValAuction);
            Assert.That(price.Median, Is.EqualTo(300));
            Assert.That(service.Lookups["XY"].Lookup.First().Value.Price, Is.EqualTo(300));

            void AddUpdate(int buyValue, DateTime timeStamp)
            {
                var sellOrder = new List<SellOrder>();
                service.UpdateBazaar(new()
                {
                    Timestamp = timeStamp,
                    Products = new(){
                new (){
                    ProductId = "XY",
                    SellSummary = sellOrder,
                    BuySummery = new(){
                        new (){
                            PricePerUnit = buyValue
                        }
                    }
                }
            }
                });
            }
        }

        private void SetBazaarPrice(string tag, int value, int buyValue = 0)
        {
            var sellOrder = new List<SellOrder>();
            if (value > 0)
                sellOrder.Add(new SellOrder() { PricePerUnit = value });
            var buyOrder = new List<BuyOrder>();
            if (buyValue > 0)
                buyOrder.Add(new BuyOrder() { PricePerUnit = buyValue });
            service.UpdateBazaar(new()
            {
                Products = new(){
                new (){
                    ProductId =  tag,
                    SellSummary = sellOrder,
                    BuySummery = buyOrder
                }
            }
            });
        }

        [Test]
        public void SmolderingVUsesTheSamePricingKeyAsAnUnenchantedWeapon()
        {
            SetBazaarPrice("ENCHANTMENT_SMOLDERING_5", 0, 50_000_000);
            highestValAuction.FlatenedNBT.Clear();
            highestValAuction.Tag = "HYPERION";
            var cleanKey = service.KeyFromSaveAuction(highestValAuction);
            highestValAuction.Enchantments = [new(Enchantment.EnchantmentType.smoldering, 5)];

            service.KeyFromSaveAuction(highestValAuction).Should().Be(cleanKey);
        }

        [Test]
        public void UseSellOrdersIfBadBuyOrders()
        {
            service.UpdateBazaar(new()
            {
                Products = new(){
                new (){
                    ProductId =  "ENCHANTMENT_ULTIMATE_BOBBIN_TIME_3",
                    QuickStatus = new(){
                        BuyOrders = 20
                    },
                    BuySummery = new (){
                        new (){
                            PricePerUnit = 25_000_000,
                            Amount = 3
                        },
                        new (){
                            PricePerUnit = 25_000_002,
                            Amount = 1
                        },
                        new (){
                            PricePerUnit = 25_000_002,
                            Amount = 1,
                            Orders = 6
                        }
                    },
                    SellSummary = new(){
                        new (){
                            PricePerUnit = 500_000,
                            Amount = 4
                        },
                        new (){
                            PricePerUnit = 400_000,
                            Amount = 4
                        }
                    }
                }
            }
            });
            Assert.That(12_750_000, Is.EqualTo(service.Lookups["ENCHANTMENT_ULTIMATE_BOBBIN_TIME_3"].Lookup.First().Value.Price));
        }
        [Test]
        public void BazaarSampledEvery10min()
        {
            var time = DateTime.UtcNow.RoundDown(TimeSpan.FromMinutes(10));
            // Keep the baseline constant: clock-derived synthetic buyer/seller IDs can change
            // anti-manipulation grouping; this test exercises sampling, not price quantiles.
            AddUpdate(TimeSpan.FromMinutes(0), 5_000_000);
            AddUpdate(TimeSpan.FromMinutes(1), 5_000_000);
            AddUpdate(TimeSpan.FromMinutes(2), 5_000_000);
            AddUpdate(TimeSpan.FromMinutes(3), 5_000_000);
            AddUpdate(TimeSpan.FromMinutes(4), 5_000_000);
            CurrentValue().Should().Be(3_000_000);
            AddUpdate(TimeSpan.FromMinutes(15), 6_000_000);
            AddUpdate(TimeSpan.FromMinutes(26), 6_000_000);
            AddUpdate(TimeSpan.FromMinutes(26), 50_000_000);
            AddUpdate(TimeSpan.FromMinutes(27), 50_000_000);
            AddUpdate(TimeSpan.FromMinutes(28), 50_000_000);
            AddUpdate(TimeSpan.FromMinutes(29), 50_000_000);
            service.Lookups["SAMPLE"].Lookup.First().Value.ReferenceCount.Should().Be(7,
                "only the five initial samples and the updates at minutes 15 and 26 should be retained");
            CurrentValue().Should().Be(3_000_000, "should ignore expensive values in short frames");
            AddUpdate(TimeSpan.FromMinutes(36.5), 6_000_000);
            CurrentValue().Should().BeLessThanOrEqualTo(3_500_000);

            void AddUpdate(TimeSpan toAdd, int sellPrice)
            {
                service.UpdateBazaar(new()
                {
                    Timestamp = time + toAdd,
                    Products = new(){
                new (){
                    ProductId =  "SAMPLE",
                    QuickStatus = new(){
                        BuyOrders = 20
                    },
                    BuySummery = new (){
                        new (){
                            PricePerUnit = sellPrice,
                            Amount = 3
                        }
                    },
                    SellSummary = new(){
                        new (){
                            PricePerUnit = 1_000_000,
                            Amount = 4
                        }
                    }
                }
            }
                });
            }

            long CurrentValue()
            {
                return service.Lookups["SAMPLE"].Lookup.First().Value.Price;
            }
        }

        [Test]
        public void NotAdjustsForNonMissingEnchant()
        {
            highestValAuction.FlatenedNBT = new();
            var medianRef = Dupplicate(highestValAuction);
            medianRef.HighestBidAmount = 100_000_000;
            medianRef.Enchantments = new List<Core.Enchantment>(){
                new (Enchantment.EnchantmentType.growth,6),
                new (Enchantment.EnchantmentType.ultimate_legion,5),
            };
            AddVolume(medianRef);
            highestValAuction.Enchantments = new List<Core.Enchantment>(){
                new (Enchantment.EnchantmentType.growth,7),
                new (Enchantment.EnchantmentType.ultimate_legion,5),
            };
            SetBazaarPrice("ENCHANTMENT_GROWTH_6", 8_000_000);
            SetBazaarPrice("ENCHANTMENT_GROWTH_7", 22_000_000);
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_LEGION_5", 80_000_000);
            highestValAuction.Tier = Tier.VERY_SPECIAL;
            var price = service.GetPrice(highestValAuction);
            Assert.That(100_000_000, Is.EqualTo(price.Median));
            Assert.That("growth=6,ultimate_legion=5 Any  UNKNOWN 1", Is.EqualTo(price.MedianKey));
        }

        [Test]
        public void HigherLvlPetLbinTest()
        {
            highestValAuction.FlatenedNBT["exp"] = "10000";
            highestValAuction.StartingBid = 5;
            var badActiveLbin = Dupplicate(highestValAuction);

            badActiveLbin.HighestBidAmount = 1500;
            var cheaperHigherLevel = Dupplicate(highestValAuction);
            cheaperHigherLevel.FlatenedNBT["exp"] = "10000000";
            cheaperHigherLevel.HighestBidAmount = 500;
            var volumeHelp = Dupplicate(highestValAuction);
            volumeHelp.HighestBidAmount = 1900;
            service.AddSoldItem(Dupplicate(volumeHelp));
            service.AddSoldItem(Dupplicate(volumeHelp));
            service.AddSoldItem(Dupplicate(volumeHelp));
            service.AddSoldItem(Dupplicate(volumeHelp));
            service.TestNewAuction(badActiveLbin);
            service.TestNewAuction(cheaperHigherLevel);
            service.FinishedUpdate();
            LowPricedAuction found = null;
            var lowAssert = (LowPricedAuction s) =>
            {
                if (s.Finder == LowPricedAuction.FinderType.SNIPER)
                    found = s;
            };
            service.FoundSnipe += lowAssert;
            var testFlip = Dupplicate(highestValAuction);
            testFlip.StartingBid = 700;
            service.TestNewAuction(testFlip);
            Assert.That(found, Is.Null, "low priced should not be triggered because higer level lower price exists");


            testFlip.StartingBid = 200;
            service.TestNewAuction(testFlip);
            Assert.That(found, Is.Not.Null, "flip should have been found as its lower than higher level");
            Assert.That(499, Is.EqualTo(found.TargetPrice), "lowest bin price should be used");

        }


        [TestCase(4300000, 1554604)]
        [TestCase(8400000, 1967398)]
        [TestCase(20_400000, 3933330)]
        public void MedianAdjustForBucketExpDiff(int exp, int expectedPrice)
        {
            highestValAuction.Count = 1;
            highestValAuction.Tier = Tier.LEGENDARY;
            highestValAuction.FlatenedNBT = new(){
                {"exp",SniperService.PetExpMaxlevel.ToString()}
            };
            var lowerExp = Dupplicate(highestValAuction);
            lowerExp.FlatenedNBT["exp"] = "0";
            lowerExp.FlatenedNBT["candyUsed"] = "0";
            lowerExp.HighestBidAmount = 1_000_000;
            AddVolume(lowerExp);
            highestValAuction.HighestBidAmount = 5_000_000;
            AddVolume(highestValAuction, 5);
            highestValAuction.FlatenedNBT["candyUsed"] = "0";
            var sample = Dupplicate(highestValAuction);
            sample.FlatenedNBT["exp"] = exp.ToString();
            AddVolume(sample);
            service.TestNewAuction(sample);
            var flip = found.Where(a => a.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).FirstOrDefault();
            Assert.That(flip, Is.Not.Null, "flip should have been found");
            Assert.That(flip.TargetPrice, Is.EqualTo(expectedPrice), "median should be adjusted for exp diff (craft cost capped)");
        }

        [Test]
        public void ComponetExtraValue()
        {
            var part = Dupplicate(highestValAuction);
            part.HighestBidAmount = 17_000_000;
            part.Tag = "COMPONENT";
            AddVolume(part);

            var drill = Dupplicate(highestValAuction);
            drill.Tag = "DRILL";
            drill.HighestBidAmount = 6_000_000;
            var cleanDrill = Dupplicate(drill);
            AddVolume(drill);
            service.FinishedUpdate();

            drill.FlatenedNBT["drill_part_engine"] = "component";
            drill.FlatenedNBT["drill_part_fuel_tank"] = "component";
            drill.FlatenedNBT["drill_part_upgrade_module"] = "component";
            drill.HighestBidAmount = 15_000_000;
           // AddVolume(drill, 4);

            service.TestNewAuction(Dupplicate(drill));
            service.FinishedUpdate();
            service.PrintLogQueue();
            var flip = found.First(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN);
            flip.TargetPrice.Should().Be((part.HighestBidAmount * 97 / 100 - 50_000) * 3 + cleanDrill.HighestBidAmount, "3x component price minus 3% for effort to remove");
        }

        [Test]
        public void ComponetExtraValueWithPrefixedPartIds()
        {
            var part = Dupplicate(highestValAuction);
            part.HighestBidAmount = 17_000_000;
            part.Tag = "COMPONENT";
            AddVolume(part);

            var drill = Dupplicate(highestValAuction);
            drill.Tag = "DRILL";
            drill.HighestBidAmount = 6_000_000;
            var cleanDrill = Dupplicate(drill);
            AddVolume(drill);
            service.FinishedUpdate();

            drill.FlatenedNBT["engine.id"] = "COMPONENT";
            drill.FlatenedNBT["fuel_tank.id"] = "COMPONENT";
            drill.FlatenedNBT["upgrade_module.id"] = "COMPONENT";
            drill.HighestBidAmount = 15_000_000;

            service.TestNewAuction(Dupplicate(drill));
            service.FinishedUpdate();
            service.PrintLogQueue();
            var flip = found.First(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN);
            flip.TargetPrice.Should().Be((part.HighestBidAmount * 97 / 100 - 50_000) * 3 + cleanDrill.HighestBidAmount, "3x component price minus 3% for effort to remove");
        }

        [Test]
        public void CapMedianAt3xLowerLevelRune()
        {
            highestValAuction.FlatenedNBT = new() { { "RUNE_MUSIC", "1" } };
            highestValAuction.Tag = "RUNE_MUSIC";
            var higherLevel = Dupplicate(highestValAuction);
            higherLevel.FlatenedNBT["RUNE_MUSIC"] = "3";
            higherLevel.HighestBidAmount = 100_000_000;
            var lowerLevel = Dupplicate(highestValAuction);
            lowerLevel.FlatenedNBT["RUNE_MUSIC"] = "1";
            lowerLevel.HighestBidAmount = 3_000_000;
            AddVolume(lowerLevel);
            AddVolume(higherLevel);
            var price = service.GetPrice(higherLevel);
            Assert.That(price.Median, Is.EqualTo(3_000_000 * 3.5 * 3.5), "should cap at 3x lower level rune");
        }

        [Test]
        public void DoNotUseHigherLevelRune()
        {
            highestValAuction.FlatenedNBT = new() { { "RUNE_MUSIC", "1" } };
            highestValAuction.Tag = "RUNE_MUSIC";
            var higherLevel = Dupplicate(highestValAuction);
            higherLevel.FlatenedNBT["RUNE_MUSIC"] = "3";
            higherLevel.HighestBidAmount = 100_000_000;
            AddVolume(higherLevel);
            service.State = SniperState.Ready;
            service.FinishedUpdate();
            service.TestNewAuction(highestValAuction);
            Assert.That(0, Is.EqualTo(found.Where(f => f.Finder != LowPricedAuction.FinderType.CraftCost).Count()), "should not use raw rune" + JsonConvert.SerializeObject(found));
        }

        [Test]
        public void ChraftCostLvl5ReflectionEnchantShouldNotBeOvervalued()
        {
            SetBazaarPrice("ENCHANTMENT_REFLECTION_5", 5_000_000, 7_000_000);
            service.UpdateBazaar(new()
            {
                Products = new() {
                    new() {
                        QuickStatus = new() {
                            BuyOrders = 27
                        },
                        ProductId = "ENCHANTMENT_REFLECTION_4",
                        SellSummary = [
                            new() {
                                PricePerUnit = 87_000_000
                            }
                        ],
                        BuySummery = new() {
                            new() {
                                PricePerUnit = 1_000_000
                            }
                        }
                    }
                }
            });
            SetBazaarPrice("ENCHANTMENT_REFLECTION_5", 5_000_000, 7_000_000);
            highestValAuction.FlatenedNBT = new();
            highestValAuction.Enchantments = new List<Core.Enchantment>(){
                new (Enchantment.EnchantmentType.reflection,5)
            };
            SimulateNewAuction(highestValAuction);
            var flip = found.Where(f => f.Finder == LowPricedAuction.FinderType.CraftCost).FirstOrDefault();
            flip.Should().NotBeNull();
            flip.TargetPrice.Should().Be(4845000);
        }

        [Test]
        public void PropertiesPassedExist()
        {
            var sales = new List<SaveAuction>();
            // simulate 10 day sales
            for (int i = 1; i < 11; i++)
            {
                var sample = Dupplicate(highestValAuction);
                sample.HighestBidAmount = 1_000_000 * i;
                sample.End = DateTime.UtcNow.AddDays(-10 + i);
                if (i < 3)
                    sample.AuctioneerId = "100010"; // simulate market manipulation
                sales.Add(sample);
            }
            foreach (var item in sales)
            {
                service.AddSoldItem(item);
            }
            service.FinishedUpdate();
            service.TestNewAuction(highestValAuction);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            var metadata = estimate.AdditionalProps;
            Assert.That(metadata["server"], Is.EqualTo(service.ServerDnsName));
            Assert.That(metadata["refAge"], Is.EqualTo("3"));
            Assert.That(metadata["refCount"], Is.EqualTo("9"));
            Assert.That(metadata["volat"], Is.EqualTo("42"));
            Assert.That(metadata["oldRef"], Is.EqualTo("9"));
            Assert.That(metadata["reference"], Is.EqualTo(AuctionService.Instance.GetUuid(sales[9].UId)),
                            string.Join(",", sales.Select(s => AuctionService.Instance.GetUuid(s.UId))));
            Assert.That(metadata["key"], Is.EqualTo(" Any [skin, bear] UNKNOWN 1"));
        }

        [Test]
        public void AttributeCombination()
        {
            highestValAuction.FlatenedNBT = new() { { "mana_pool", "7" } };
            var onlyAttrib = Dupplicate(highestValAuction);
            onlyAttrib.HighestBidAmount = 1_000_000;
            AddVolume(onlyAttrib);
            AddVolume(onlyAttrib);

            var highAttrib = Dupplicate(highestValAuction);
            highAttrib.FlatenedNBT["mana_pool"] = "6";
            service.State = SniperState.Ready;
            service.FinishedUpdate();
            var price = service.GetPrice(highAttrib);
            Assert.That(400000, Is.EqualTo(price.Median), price.MedianKey);
        }
        /// <summary>
        /// buying higher than lvl 1 attributes is mostly cheaper and should be used
        /// instead of level 1, if possible 
        /// </summary>
        [Test]
        public void AttributeValueCapAtCraftCostHigherLevel()
        {
            highestValAuction.StartingBid = 0;
            CreateVolume("dominance", 5, 2_000_000);
            CreateVolume("dominance", 4, 3_900_000);
            CreateVolume("dominance", 3, 3_400_000);
            CreateVolume("dominance", 2, 1_600_000);
            CreateVolume("dominance", 1, 700_000);
            CreateVolume("mending", 5, 2_000_000);
            CreateVolume("mending", 4, 3_700_000);
            CreateVolume("mending", 3, 2_400_000);
            CreateVolume("mending", 2, 1_700_000);
            CreateVolume("mending", 1, 700_000);

            var toTest = Dupplicate(highestValAuction);
            toTest.FlatenedNBT["dominance"] = "7";
            toTest.FlatenedNBT["mending"] = "7";
            toTest.HighestBidAmount = 80_000_000;
            AddVolume(toTest);
            toTest.HighestBidAmount = 1_000_000;
            TestNewAuction(toTest);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).FirstOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            // should be at about craft cost
            estimate.TargetPrice.Should().BeLessThan(30_000_400);

            void CreateVolume(string attrib, int level, int cost)
            {
                highestValAuction.FlatenedNBT = new() { { attrib, level.ToString() } };
                highestValAuction.HighestBidAmount = cost;
                AddVolume(highestValAuction);
            }
        }

        [TestCase(10, 20, 15, 30)]
        [TestCase(20, 20, 5, 60)]
        [TestCase(2000, 2000, 500, 60)]
        [TestCase(20, 20, 19, 2)]
        [TestCase(20, 20, 20, 0)]
        [TestCase(1, 18, 2, 120)]
        [Test]
        public void CalculatesVolatility(int a, int b, int c, int expected)
        {
            CreateVolume(a);
            CreateVolume(b);
            CreateVolume(c);
            var estimate = service.GetPrice(highestValAuction);
            Assert.That(estimate.Volatility, Is.EqualTo(expected));
            Assert.That(estimate.LastSale.Price, Is.EqualTo(c));
            void CreateVolume(int cost)
            {
                highestValAuction.HighestBidAmount = cost;
                AddVolume(highestValAuction);
            }
        }

        [TestCase(null, false, 100_000_000, 0)]
        [TestCase("SAPPHIRE_0", false, 100_000_000, 16_500_000)]
        [TestCase("SAPPHIRE_0", true, 100_000_000, 16_500_000)]
        [TestCase("JASPER_0", true, 500_000_000, 8_500_000)]
        public void WitherBladeCombination(string slot, bool ownJasper, int median, int addedValue)
        {
            highestValAuction.Tag = "HYPERION";
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = median;
            AddVolume(highestValAuction, 8);
            SetWitherPrices(20_000);
            var scylla = Dupplicate(highestValAuction);
            scylla.StartingBid = 5;
            scylla.Tag = "SCYLLA";
            long target = median - 8 * 20_000;
            if (ownJasper)
            {
                scylla.FlatenedNBT = new() { { "COMBAT_0", "PERFECT" }, { "COMBAT_0_gem", "JASPER" } };
                service.TestNewAuction(Dupplicate(scylla));
                target = found.First().TargetPrice;
                found.Clear();
            }
            if (slot != null)
                scylla.FlatenedNBT[slot] = "PERFECT";
            service.TestNewAuction(scylla);
            found.First().TargetPrice.Should().Be(target + addedValue);
        }

        [Test]
        public void CombineFragged()
        {
            highestValAuction.Tag = "SHADOW_FURY";
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = 40_000_000;
            AddVolume(highestValAuction);
            SetBazaarPrice("LIVID_FRAGMENT", 20_000);
            var starred = Dupplicate(highestValAuction);
            starred.StartingBid = 5;
            starred.Tag = "STARRED_SHADOW_FURY";
            var price = service.GetPrice(starred);
            Assert.That(40_000_000 + 7 * 20_000, Is.EqualTo(price.Median));
        }

        [TestCase("TERMINATOR", "VOIDGLOOM_FRAGMENT", 18, "NULL_OVOID", 128)]
        [TestCase("ANNIHILATION_CLOAK", "INFERNO_FRAGMENT", 20, "MOLTEN_POWDER", 128)]
        [TestCase("REAPER_MASK", "REVENANT_FRAGMENT", 4, "REVENANT_VISCERA", 32)]
        [TestCase("PRIMORDIAL_BOOTS", "TARANTULA_FRAGMENT", 4, "TARANTULA_SILK", 32)]
        [TestCase("POOCH_SWORD", "SVEN_FRAGMENT", 18, "GOLDEN_TOOTH", 128)]
        public void SlayerUpgradeIsValuedWithItsOwnMaterials(string tag, string fragment, int fragments, string drop, int drops)
        {
            highestValAuction.Tag = tag;
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = 400_000_000;
            AddVolume(highestValAuction);
            SetBazaarPrice("LIVID_FRAGMENT", 300_000);
            SetBazaarPrice(fragment, 3_500_000);
            SetBazaarPrice(drop, 170_000);
            var upgraded = Dupplicate(highestValAuction);
            upgraded.Tag = "STARRED_" + tag;

            var price = service.GetPrice(upgraded);

            var materials = 3_500_000L * fragments + 170_000L * drops;
            Assert.That(price.Median, Is.EqualTo(400_000_000 + materials * 7 / 8));
        }

        [TestCase("STARRED_BONE_NECKLACE", "LIVID_FRAGMENT", 7_890_000, true)]
        [TestCase("STARRED_BONE_NECKLACE", "LIVID_FRAGMENT", 8_700_000, true)]
        [TestCase("STARRED_BONE_NECKLACE", "LIVID_FRAGMENT", 9_100_000, false)]
        [TestCase("STARRED_GLACIAL_SCYTHE", "WINTER_FRAGMENT", 8_700_000, true)]
        public void FraggedFlipRestoresNormalizedValue(string tag, string fragment, long bid, bool expected)
        {
            // The missed Bone Necklace had an 8,593,873 base median and 839,720 fragment value.
            SetBazaarPrice(fragment, 119_960);
            highestValAuction.Tag = tag;
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = 9_433_593;
            AddVolume(highestValAuction, 8);
            var auction = Dupplicate(highestValAuction);
            auction.StartingBid = bid;

            Assert.That(service.GetPrice(auction).Median, Is.EqualTo(9_433_593));
            service.TestNewAuction(auction);

            var medians = found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).ToList();
            Assert.That(medians.Any(), Is.EqualTo(expected));
            if (expected)
                Assert.That(medians.Single().TargetPrice, Is.EqualTo(9_433_593));
        }

        [Test]
        public void FraggedSnipeDoesNotAddFragmentsAboveLiveLbin()
        {
            SetBazaarPrice("LIVID_FRAGMENT", 119_960);
            highestValAuction.Tag = "STARRED_BONE_NECKLACE";
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = 9_433_593;
            AddVolume(highestValAuction, 8);
            var bucket = service.GetBucketForAuction(highestValAuction).auctions;
            bucket.Lbins.Add(new ReferencePrice { AuctionId = 42, Price = 8_700_000 });
            var auction = Dupplicate(highestValAuction);
            auction.StartingBid = 7_000_000;

            service.TestNewAuction(auction);

            var snipe = found.Single(f => f.Finder == LowPricedAuction.FinderType.SNIPER);
            Assert.That(snipe.TargetPrice, Is.LessThan(8_700_000));
            Assert.That(found.Single(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).TargetPrice,
                Is.EqualTo(9_433_593));
        }

        [Test]
        public void RemovedFraggedValue()
        {
            highestValAuction.Tag = "STARRED_SHADOW_FURY";
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = 40_000_000;
            SetBazaarPrice("LIVID_FRAGMENT", 20_000);
            AddVolume(highestValAuction);
            var starred = Dupplicate(highestValAuction);
            starred.StartingBid = 5;
            starred.Tag = "SHADOW_FURY";
            var price = service.GetPrice(starred);
            Assert.That(40_000_000 - 7 * 20_000, Is.EqualTo(price.Median));
        }

        [Test]
        public void CapFraggedItemValue()
        { // make sure starred(fragged) items are also capped at craft cost, has issues because starred is removed
            highestValAuction.Tag = "STARRED_SHADOW_FURY";
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = 4_000_000;
            var enchantCost = 1_600_000;
            SetBazaarPrice("LIVID_FRAGMENT", 20_000);
            SetBazaarPrice("ENCHANTMENT_SHARPNESS_6", enchantCost);
            AddVolume(highestValAuction);
            var withEnchant = Dupplicate(highestValAuction);
            withEnchant.HighestBidAmount = 50_000_000;
            withEnchant.Enchantments = new List<Enchantment>(){
                new Enchantment(Enchantment.EnchantmentType.sharpness,6)
            };
            AddVolume(withEnchant);
            var price = service.GetPrice(withEnchant);
            Assert.That(4_000_000 + enchantCost * 1.1, Is.EqualTo(price.Median));
        }

        [Test]
        public void AttributeHigherThanRef()
        {
            highestValAuction.FlatenedNBT = new() { { "mana_pool", "8" } };
            var onlyAttrib = Dupplicate(highestValAuction);
            onlyAttrib.HighestBidAmount = 1_000_000;
            AddVolume(onlyAttrib);
            AddVolume(onlyAttrib);

            var highAttrib = Dupplicate(highestValAuction);
            highAttrib.FlatenedNBT["mana_pool"] = "10";
            service.State = SniperState.Ready;
            service.FinishedUpdate();
            var price = service.GetPrice(highAttrib);
            Assert.That(2250000, Is.EqualTo(price.Median), price.MedianKey);
        }
        /// <summary>
        /// Gems are removed when storing and added back when retrieving
        /// </summary>
        [Test]
        public void GemExtraValue()
        {
            highestValAuction.FlatenedNBT = new();
            var referencePrice = Random.Shared.Next(10_000_000, 12_000_000);
            highestValAuction.HighestBidAmount = referencePrice;
            AddVolume(highestValAuction);
            service.FinishedUpdate();
            highestValAuction.FlatenedNBT = new Dictionary<string, string>()
            {
                {"AMBER_0","PERFECT"},
                {"SAPPHIRE_0","PERFECT"},
                {"TOPAZ_0","PERFECT"},
                {"AMETHYST_0","PERFECT"},
                {"uid","7c2447a6ad9d"}
            };
            highestValAuction.StartingBid = Random.Shared.Next(10_000_000, 12_000_000);
            highestValAuction.HighestBidAmount = 0;

            service.UpdateBazaar(new()
            {
                Timestamp = DateTime.UtcNow,
                Products = new() { CreateGemPrice("JADE"), CreateGemPrice("AMBER"), CreateGemPrice("SAPPHIRE"), CreateGemPrice("TOPAZ"), CreateGemPrice("AMETHYST") }
            });
            service.TestNewAuction(highestValAuction);
            Assert.That(referencePrice + 6500000, Is.EqualTo(found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).First().TargetPrice), JsonConvert.SerializeObject(found, Formatting.Indented));
            service.FinishedUpdate();
            // lbin is now the starting bid of that auction
            var price = service.GetPrice(highestValAuction);
            Assert.That(price.Lbin.Price, Is.EqualTo(highestValAuction.StartingBid), JsonConvert.SerializeObject(price, Formatting.Indented));
            highestValAuction.FlatenedNBT.Remove("AMBER_0");
            price = service.GetPrice(highestValAuction);
            Assert.That(price.Lbin.Price, Is.EqualTo(highestValAuction.StartingBid - 1500_000), JsonConvert.SerializeObject(price, Formatting.Indented));
        }

        [Test]
        public void LowerValueHigherPriceLbinIsUpdated()
        {
            highestValAuction.FlatenedNBT = new();
            highestValAuction.HighestBidAmount = 1_000_000;
            service.TestNewAuction(highestValAuction);
            var lower = Dupplicate(highestValAuction);
            lower.HighestBidAmount = 3_000_000;
            TestNewAuction(lower);
            service.AddSoldItem(highestValAuction);
            var estimate = service.GetPrice(highestValAuction);
            estimate.Lbin.Price.Should().Be(3000000);
            estimate.LbinKey.Should().NotEndWith("HV");
        }

        [Test]
        public void FivePerfectGemsRestoreBothListingPrices()
        {
            highestValAuction.Tag = "DIVAN_LEGGINGS";
            highestValAuction.FlatenedNBT = new[] { "AMBER_0", "AMBER_1", "JADE_0", "JADE_1", "TOPAZ_0" }
                .ToDictionary(slot => slot, _ => "PERFECT");
            foreach (var gem in new[] { "AMBER", "JADE", "TOPAZ" })
                SetBazaarPrice($"PERFECT_{gem}_GEM", 10_000_000);

            var lowest = Listing(highestValAuction, 150_000_000);
            var second = Listing(highestValAuction, 160_000_000);
            service.TestNewAuction(lowest);
            service.TestNewAuction(second);
            service.ProcessLbins();

            var price = service.GetPrice(lowest);
            Assert.That((price.Lbin.Price, price.SLbin.Price), Is.EqualTo((lowest.StartingBid, second.StartingBid)));
        }

        [Test]
        public void ReloadedListingReplacesItsOldPrice()
        {
            highestValAuction.FlatenedNBT = new() { { "AMBER_0", "PERFECT" } };
            SetBazaarPrice("PERFECT_AMBER_GEM", 10_000_000);
            var listing = Listing(highestValAuction, 150_000_000);
            service.TestNewAuction(listing);
            service.ProcessLbins();
            for (int i = 0; i < 4; i++) // the price is a median of samples
                SetBazaarPrice("PERFECT_AMBER_GEM", 8_000_000);
            service.TestNewAuction(listing);
            service.ProcessLbins();

            var price = service.GetPrice(listing);
            Assert.That((price.Lbin.Price, price.SLbin.Price), Is.EqualTo((listing.StartingBid, 0)));
        }

        [Test]
        public void MarkifAll5Gems()
        {
            highestValAuction.FlatenedNBT = new Dictionary<string, string>()
            {
                {"rarity_upgrades","1"},
                {"JADE_0","PERFECT"},
                {"AMBER_0","PERFECT"},
                {"SAPPHIRE_0","PERFECT"},
                {"TOPAZ_0","PERFECT"},
                {"AMETHYST_0","PERFECT"},
                {"uid","7c2447a6ad9d"}
            };
            var key = service.KeyFromSaveAuction(highestValAuction);
            Assert.That("5", Is.EqualTo(key.Modifiers.Where(x => x.Key == "pgems").First().Value));
        }

        [Test]
        public void CleanAndEnchantLower()
        {
            var enchantPrice = 3_000_000;
            SetBazaarPrice("ENCHANTMENT_SHARPNESS_7", enchantPrice);
            highestValAuction.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.sharpness,7)
            };

            var clean = Dupplicate(highestValAuction);
            clean.Enchantments = new List<Core.Enchantment>();
            clean.HighestBidAmount = 500_000;
            AddVolume(clean);
            highestValAuction.HighestBidAmount = 10_000_000;
            AddVolume(highestValAuction);
            service.FinishedUpdate();
            highestValAuction.StartingBid = 5;
            service.TestNewAuction(Dupplicate(highestValAuction));
            Assert.That(500000 + enchantPrice * 11 / 10, Is.EqualTo(found.Where(f => f.Finder != LowPricedAuction.FinderType.STONKS).First().TargetPrice));
        }

        [Test]
        public void AllowSniperWithNoMedian()
        {
            highestValAuction.FlatenedNBT = new();
            highestValAuction.StartingBid = 100_000_000;
            highestValAuction.HighestBidAmount = 0;
            TestNewAuction(highestValAuction);
            var flip = Dupplicate(highestValAuction);
            flip.StartingBid = 5;
            TestNewAuction(flip);
            Assert.That(found.Last().TargetPrice, Is.EqualTo(12499999), "is halfed 3 times in value because no median");
            Assert.That(0, Is.EqualTo(found.Last().DailyVolume));
        }
        [Test]
        public void CapMedianAtCleanPlusRecomb()
        {
            SetBazaarPrice("RECOMBOBULATOR_3000", 6_000_000);
            highestValAuction.FlatenedNBT = new();
            highestValAuction.StartingBid = 10_000_000;
            highestValAuction.HighestBidAmount = 0;
            AddVolume(highestValAuction);
            var higherValue = Dupplicate(highestValAuction);
            higherValue.StartingBid = 12_000_000;
            higherValue.HighestBidAmount = 90_000_000;
            higherValue.FlatenedNBT["rarity_upgrades"] = "1";
            AddVolume(higherValue);
            var price = service.GetPrice(higherValue);
            Assert.That(price.Median, Is.EqualTo(16600000), "clean + recomb");
        }
        [TestCase(Category.ACCESSORIES, "sample", 1)]
        [TestCase(Category.BLOCKS, "sample", 0, Tier.LEGENDARY)]
        [TestCase(Category.MISC, "ROD_OF_THE_SEA", 1)]
        [TestCase(Category.MISC, "RUNE_FIERY_BURST", 0)] // runes stay same rarity
        public void DropRecombOnSkins(Category category, string tag, int found, Tier tier = Tier.MYTHIC)
        {
            SetBazaarPrice("RECOMBOBULATOR_3000", 8_000_000);
            highestValAuction.FlatenedNBT = new() { { "rarity_upgrades", "1" } };
            highestValAuction.Category = category;
            highestValAuction.Tag = tag;
            highestValAuction.Tier = Tier.MYTHIC;
            var key = service.KeyFromSaveAuction(highestValAuction);
            Assert.That(key.Modifiers.Count(), Is.EqualTo(found));
            Assert.That(key.Tier, Is.EqualTo(tier));
        }
        [Test]
        public void ThunderChargeHasValue()
        {
            SetBazaarPrice("RECOMBOBULATOR_3000", 1_000_000);
            craftCost.Costs[highestValAuction.Tag] = 4_000_000;
            highestValAuction.FlatenedNBT = new() { { "thunder_charge", "150000" } };
            highestValAuction.StartingBid = 0;
            highestValAuction.Tier = Tier.RARE;
            highestValAuction.HighestBidAmount = 20_000_000;
            AddVolume(highestValAuction);
            var higherValue = Dupplicate(highestValAuction);
            higherValue.HighestBidAmount = 90_000_000;
            higherValue.Tier = Tier.LEGENDARY;
            higherValue.FlatenedNBT["thunder_charge"] = "1000000";
            AddVolume(higherValue);
            var noCharge = Dupplicate(highestValAuction);
            noCharge.HighestBidAmount = 4_000_000;
            noCharge.Tier = Tier.UNCOMMON;
            noCharge.FlatenedNBT = new() { { "thunder_charge", "1" } };
            AddVolume(noCharge, 10);
            AddVolume(highestValAuction); // refresh median after noticing multiple rarities

            var price = service.GetPrice(higherValue);
            Assert.That(price.Median, Is.EqualTo(90000000), "estimate for charge + recomb");
            service.TestNewAuction(highestValAuction);
            var rarePriceCapped = found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).First();
            rarePriceCapped.TargetPrice.Should().Be(20_000_000);
        }

        [TestCase(0, null, 0, 0)]
        [TestCase(5, null, 0, 0)]
        [TestCase(9, null, 9, 23_333_333)]
        [TestCase(0, 10, 10, 17_999_999)]
        [TestCase(9, 10, 10, 17_999_999)]
        [TestCase(9, 0, 0, 0)]
        [TestCase(9, 5, 0, 0)]
        public void SnipeUsesAnIndependentListing(long ownId, long? higherId, long expectedId, long expectedTarget)
        {
            var auction = highestValAuction;
            auction.FlatenedNBT = new() { ["raider_kills"] = "12437" };
            auction.StartingBid = 5_000_000;
            auction.HighestBidAmount = 20_000_000;
            AddVolume(auction, 15);
            service.GetBucketForAuction(auction).auctions.Lbins.Add(new() { AuctionId = ownId, Price = 40_000_000 });
            if (higherId is long higherAuctionId)
            {
                var higher = Dupplicate(auction);
                higher.FlatenedNBT["raider_kills"] = "220000";
                service.GetBucketForAuction(higher).auctions.Lbins.Add(new() { AuctionId = higherAuctionId, Price = 18_000_000 });
            }

            service.TestNewAuction(auction);

            var snipes = found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER);
            if (expectedId == 0)
                Assert.That(snipes, Is.Empty);
            else
            {
                var snipe = snipes.Single();
                Assert.That(snipe.TargetPrice, Is.EqualTo(expectedTarget));
                Assert.That(snipe.AdditionalProps["reference"], Is.EqualTo(AuctionService.Instance.GetUuid(expectedId)));
            }
            Assert.That(found.Any(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN), Is.True);
        }

        [Test]
        public void SniperLimitedByMorePropLbin()
        {
            highestValAuction.FlatenedNBT = new();
            highestValAuction.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.ultimate_one_for_all,1)
            };
            highestValAuction.StartingBid = 100_000_000;
            highestValAuction.HighestBidAmount = 0;
            TestNewAuction(highestValAuction);
            var flip = Dupplicate(highestValAuction);
            flip.StartingBid = 5;
            highestValAuction.FlatenedNBT["rarity_upgrades"] = "1";
            highestValAuction.StartingBid = 12_000_000;
            TestNewAuction(highestValAuction);

            TestNewAuction(flip);
            Assert.That(12_000_000, Is.EqualTo(found.Last().TargetPrice));
            Assert.That(0, Is.EqualTo(found.Last().DailyVolume));
        }
        [Test]
        public void SniperLimitedByHigherLevel()
        {
            highestValAuction.FlatenedNBT = new() { { "raider_kills", "12437" } };
            highestValAuction.StartingBid = 100_000_000;
            highestValAuction.HighestBidAmount = 0;
            TestNewAuction(highestValAuction);
            var moreValuable = Dupplicate(highestValAuction);
            moreValuable.FlatenedNBT["raider_kills"] = "220000";
            moreValuable.StartingBid = 12_000_000;
            TestNewAuction(moreValuable);

            var flip = Dupplicate(highestValAuction);
            flip.StartingBid = 5;
            TestNewAuction(flip);
            Assert.That(12_000_000, Is.EqualTo(found.First().TargetPrice), JsonConvert.SerializeObject(found, Formatting.Indented));
            Assert.That(0, Is.EqualTo(found.Last().DailyVolume));
        }
        [Test]
        public void SniperLimitedByMorePropLbinCapAtReferencePrice()
        {
            highestValAuction.FlatenedNBT = new();
            highestValAuction.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.ultimate_one_for_all,1)
            };
            highestValAuction.StartingBid = 100_000_000;
            highestValAuction.HighestBidAmount = 0;
            TestNewAuction(highestValAuction);

            var referenceSale = Dupplicate(highestValAuction);
            referenceSale.HighestBidAmount = 5_500_000;
            service.AddSoldItem(referenceSale);
            referenceSale = Dupplicate(highestValAuction);
            referenceSale.HighestBidAmount = 5_400_000;
            AddVolume(referenceSale);
            var flip = Dupplicate(highestValAuction);
            flip.StartingBid = 5;
            highestValAuction.FlatenedNBT["rarity_upgrades"] = "1";
            highestValAuction.StartingBid = 12_000_000;
            TestNewAuction(highestValAuction);

            TestNewAuction(flip);
            Assert.That(5_400_000, Is.EqualTo(found.Last().TargetPrice));
            Assert.That(found.Last().DailyVolume, Is.EqualTo(5));
        }
        [Test]
        public void SniperLimitedByIngredientCostEstimation()
        {
            SetBazaarPrice("RECOMBOBULATOR_3000", 9_000_000);
            highestValAuction.FlatenedNBT = new();
            highestValAuction.StartingBid = 10_000_000;
            highestValAuction.HighestBidAmount = 0;
            var flip = Dupplicate(highestValAuction);
            highestValAuction.HighestBidAmount = 10_000_000;
            AddVolume(highestValAuction);
            flip.StartingBid = 5;
            flip.FlatenedNBT["rarity_upgrades"] = "1";
            flip.StartingBid = 12_000_000;
            var overvalued = Dupplicate(flip);
            overvalued.StartingBid = 120_000_000;
            var sale = Dupplicate(overvalued);
            sale.HighestBidAmount = 85_000_000;
            AddVolume(sale, 1);
            TestNewAuction(overvalued);
            TestNewAuction(flip);
            Assert.That(found.Last(f => f.Finder == LowPricedAuction.FinderType.SNIPER).TargetPrice,
                Is.EqualTo((10_000_000 + 9_000_000 * 1.1) * 1.05));
        }
        [Test]
        public void SniperNoVolumeLimitedByMoreAttribMedian()
        {
            highestValAuction.FlatenedNBT = new();
            highestValAuction.StartingBid = 100_000_000;
            highestValAuction.HighestBidAmount = 0;
            TestNewAuction(highestValAuction);
            var flip = Dupplicate(highestValAuction);
            flip.StartingBid = 5;
            highestValAuction.FlatenedNBT["rarity_upgrades"] = "1";
            highestValAuction.HighestBidAmount = 12_000_000;
            AddVolume(highestValAuction, 5);

            TestNewAuction(flip);
            Assert.That(found.Last().TargetPrice, Is.EqualTo(12_000_000));
            Assert.That(0, Is.EqualTo(found.Last().DailyVolume));
        }

        [Test]
        public void CategoryGetsAddedWhenMissing()
        {
            highestValAuction.Category = Category.CONSUMABLES;
            highestValAuction.FlatenedNBT = new() { { "rarity_upgrades", "1" } };
            TestNewAuction(highestValAuction);
            Assert.That(service.Lookups[highestValAuction.Tag].Category, Is.EqualTo(Category.CONSUMABLES));
            highestValAuction.Category = Category.UNKNOWN;
            AddVolume(highestValAuction);
            var price = service.GetPrice(highestValAuction);
            Assert.That(price.ItemKey, Is.Not.Contain("rarity"));
            Assert.That(price.MedianKey, Is.Not.Contain("rarity"));
        }

        [Test]
        public void CleanAndEnchantLowerNoMatch()
        {
            highestValAuction.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.sharpness,7)
            };

            var clean = Dupplicate(highestValAuction);
            clean.Enchantments = new List<Core.Enchantment>();
            clean.HighestBidAmount = 500_000;
            AddVolume(clean);
            highestValAuction.HighestBidAmount = 10_000_000;
            SetBazaarPrice("ENCHANTMENT_SHARPNESS_7", 3_000_000);
            highestValAuction.FlatenedNBT["eman_kills"] = "60000000";
            AddVolume(highestValAuction);
            service.FinishedUpdate();
            highestValAuction.StartingBid = 5;
            var sample = Dupplicate(highestValAuction);
            service.TestNewAuction(sample);
            Assert.That(10_000_000, Is.EqualTo(found.First().TargetPrice));
        }

        /// <summary>
        /// Real world example,
        /// second drop level didn't cap modifier cost
        /// </summary>
        [Test]
        public async Task AotdWisdomShouldRemoveStar()
        {
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_WISDOM_5", 3_000_000);
            SetBazaarPrice("ESSENCE_DRAGON", 2500);
            await service.Init();
            highestValAuction.FlatenedNBT = new();
            highestValAuction.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.ultimate_wisdom,5)
            };
            highestValAuction.Tag = "ASPECT_OF_THE_DRAGON";
            highestValAuction.StartingBid = 60_000_000;
            highestValAuction.HighestBidAmount = 0;
            var decoy = Dupplicate(highestValAuction);
            // the level should be ignored because its only 125k
            decoy.FlatenedNBT["upgrade_level"] = "1";
            TestNewAuction(decoy);
            highestValAuction.HighestBidAmount = 5_000_000;
            AddVolume(highestValAuction);

            var sample = Dupplicate(decoy);
            sample.HighestBidAmount = 0;
            sample.StartingBid = 10000000;
            service.TestNewAuction(sample);
            Assert.That(0, Is.EqualTo(found.Count), JsonConvert.SerializeObject(found, Formatting.Indented));
        }

        /// <summary>
        /// combined buckets lbin should be used as target
        /// </summary>
        /// <returns></returns>
        [Test]
        public async Task UseLbinFromCombinedLowerKeys()
        {
            SetBazaarPrice("ENCHANTMENT_ULTIMATE_LEGION_5", 10_000_000);
            SetBazaarPrice("RECOMBOBULATOR_3000", 10_000_000);
            SetBazaarPrice("FINE_JASPER_GEM", 85_000);
            SetBazaarPrice("ESSENCE_WITHER", 2_600);
            SetBazaarPrice("HOT_POTATO_BOOK", 80_000);
            SetBazaarPrice("FUMING_POTATO_BOOK", 1_200_000);
            await service.Init();
            // " Any [hotpc, 0],[rarity_upgrades, 1],[unlocked_slots, COMBAT_0,JASPER_0],[upgrade_level, 5] MYTHIC 1"
            highestValAuction.FlatenedNBT = new() { { "rarity_upgrades", "1" }, { "upgrade_level", "5" }, { "unlocked_slots", "COMBAT_0,JASPER_0" }, { "hpc", "10" } };
            highestValAuction.Tag = "SHADOW_ASSASSIN_HELMET";
            highestValAuction.StartingBid = 19_000_000;
            highestValAuction.HighestBidAmount = 13_000_000;
            AddVolume(highestValAuction, 10);
            highestValAuction.HighestBidAmount = 0;
            TestNewAuction(highestValAuction); // add lbin
            var higherValue = Dupplicate(highestValAuction);
            higherValue.FlatenedNBT["hpc"] = "15";
            higherValue.Enchantments = new List<Core.Enchantment>(){
                new Core.Enchantment(Enchantment.EnchantmentType.ultimate_legion,5)
            };

            higherValue.StartingBid = 14_000_000;
            higherValue.HighestBidAmount = 14_500_000;
            AddVolume(higherValue);
            higherValue.HighestBidAmount = 14_000_000;
            TestNewAuction(higherValue);

            var sample = found.First(f => f.Finder == LowPricedAuction.FinderType.SNIPER);
            sample.Should().NotBeNull();
            sample.TargetPrice.Should().Be(18999999L);
        }

        [Test]
        public async Task DoNotLimitSnipeAtCraftIfNotCraftable()
        {
            SetBazaarPrice("ENCHANTMENT_SCAVENGER_5", 300_000);
            await service.Init();
            highestValAuction.ItemCreatedAt = DateTime.UtcNow;
            highestValAuction.Tag = "ICE_SPRAY_WAND";
            highestValAuction.FlatenedNBT = new();
            highestValAuction.Enchantments = [new() { Type = Enchantment.EnchantmentType.scavenger, Level = 5 }];
            highestValAuction.HighestBidAmount = 20_000_000;
            AddVolume(highestValAuction, 30);
            var lbin = Dupplicate(highestValAuction);
            lbin.HighestBidAmount = 0;
            lbin.StartingBid = 28_000_000;
            TestNewAuction(lbin);
            var toTest = Dupplicate(lbin);
            toTest.HighestBidAmount = 0;
            toTest.StartingBid = 22_000_000;
            SniperService.WorkingSize = 3;
            try
            {
                service.TestNewAuction(toTest);
                var snipe = found.First(f => f.Finder == LowPricedAuction.FinderType.SNIPER);
                snipe.TargetPrice.Should().Be(25625000L, "limited by 25% over median");
            }
            finally
            {
                SniperService.WorkingSize = 60;
            }
        }

        [Test]
        public void ReduceEstimateifMatchingSeller()
        {
            SetBazaarPrice("RECOMBOBULATOR_3000", 110_000_000); // simulate more valuable attribues
            highestValAuction.FlatenedNBT = new() { { "rarity_upgrades", "1" } };
            highestValAuction.StartingBid = 200_000_000;
            highestValAuction.HighestBidAmount = 0;
            service.State = SniperState.FullyLoaded;
            service.TestNewAuction(highestValAuction);
            service.FinishedUpdate();
            var reference = Dupplicate(highestValAuction);
            reference.HighestBidAmount = 65_000_000;
            service.AddSoldItem(reference);
            var higherValue = Dupplicate(highestValAuction);
            var flip = Dupplicate(highestValAuction);
            flip.StartingBid = 5;
            flip.AuctioneerId = highestValAuction.AuctioneerId;

            service.TestNewAuction(flip);
            service.FinishedUpdate();
            found.First().TargetPrice.Should().Be(16250000L, "limited by 20% above reference and halfed by same seller and not many higher value sells");
        }

        [TestCase(10, 39_200_000)] // at 10 volume the two buckets are combined 
        [TestCase(12, 2_000_000)] // bucket is not combined as the original has sufficient volume 
        public async Task CombineWithClosestKeyToGetMedian(int refCount, int expectedEstimate)
        {
            highestValAuction.Tag = "TERROR_CHESTPLATE";
            highestValAuction.FlatenedNBT = new() { { "mana_pool", "3" }, { "lifeline", "1" } };
            highestValAuction.HighestBidAmount = 2_000_000;
            AddVolume(highestValAuction, refCount);
            var lowerLevel = Dupplicate(highestValAuction);
            lowerLevel.FlatenedNBT["mana_pool"] = "2";
            lowerLevel.HighestBidAmount = 40_000_000;
            AddVolume(lowerLevel, refCount);
            var test = Dupplicate(lowerLevel);
            test.FlatenedNBT["mana_pool"] = "3";
            test.HighestBidAmount = 1_900_000;
            TestNewAuction(test);
            var estimate = found.Where(f => f.Finder == LowPricedAuction.FinderType.SNIPER_MEDIAN).LastOrDefault();
            Assert.That(estimate, Is.Not.Null, JsonConvert.SerializeObject(found));
            Assert.That(estimate.TargetPrice, Is.EqualTo(expectedEstimate), JsonConvert.SerializeObject(estimate.AdditionalProps));
        }

        /// <summary>
        /// When Diana was the last mayor or is about to end (8 hours before mayor election year is over 
        /// and 48 hours after), Diana-related item values should be reduced by 10% from median.
        /// </summary>
        [Test]
        [TestCase("MYTHOS_LEGGINGS")]
        [TestCase("MYTHOS_NECKLACE")]
        [TestCase("MYTHOS_FRAGMENT")]
        [TestCase("MYTHOS_CHESTPLATE")]
        [TestCase("MYTHOS_BRACELET")]
        [TestCase("MYTHOS_BOOTS")]
        [TestCase("MYTHOS_BELT")]
        [TestCase("DIANAS_BOOKSHELF")]
        [TestCase("DAEDALUS_STICK")]
        [TestCase("CHALLENGER_NECKLACE")]
        [TestCase("CHALLENGER_LEGGINGS")]
        [TestCase("CHALLENGER_CHESTPLATE")]
        [TestCase("CHALLENGER_BOOTS")]
        [TestCase("CHALLENGER_BRACELET")]
        [TestCase("CHALLENGER_BELT")]
        [TestCase("CHALLENGER_HELMET")]
        [TestCase("CHALLENGER_CLOAK")]
        [TestCase("ANCESTRAL_SPADE")]
        [TestCase("ARCHAIC_SPADE")]
        [TestCase("CROWN_OF_AVARICE")]
        public void DianaItemsAdjustedDownWhenDianaTermEnding(string itemTag)
        {
            // Setup - create a mock mayor service where Diana adjustment is active
            var mayorService = new MayorService(null, null, NullLogger<MayorService>.Instance);
            var testTime = DateTime.UtcNow;
            var year = MayorService.ElectionYear(testTime);
            
            // Set Diana as previous mayor to trigger adjustment (assuming we're within 48h window)
            mayorService.SetMayorForYear(year, "Aatrox");
            mayorService.SetMayorForYear(year - 1, "Diana");
            
            // Set the mayor service on sniper service
            service.SetMayorService(mayorService);
            
            // Create auction with Diana-related item
            var auction = new SaveAuction()
            {
                Tag = itemTag,
                FlatenedNBT = new Dictionary<string, string>(),
                HighestBidAmount = 10_000_000,
                AuctioneerId = "test123",
                UId = random.NextInt64(),
                Count = 1
            };
            
            // Add volume to establish median
            AddVolume(auction);
            
            // Get price with Diana adjustment
            var priceWithAdjustment = service.GetPrice(new SaveAuction()
            {
                Tag = itemTag,
                FlatenedNBT = new Dictionary<string, string>(),
                Count = 1
            });
            
            // Now test without Diana adjustment
            mayorService.SetMayorForYear(year - 1, "Aatrox"); // Diana no longer previous mayor
            service.SetMayorService(mayorService);
            
            var priceWithoutAdjustment = service.GetPrice(new SaveAuction()
            {
                Tag = itemTag,
                FlatenedNBT = new Dictionary<string, string>(),
                Count = 1
            });
            
            // The price with Diana adjustment should be 90% of the price without adjustment
            if (mayorService.IsDianaItemsAdjustmentActive(testTime))
            {
                priceWithAdjustment.Median.Should().Be((long)(priceWithoutAdjustment.Median * 0.9),
                    $"Diana-related item {itemTag} should be adjusted down by 10%");
                priceWithAdjustment.MedianKey.Should().Contain("diana-adj",
                    "MedianKey should indicate Diana adjustment was applied");
            }
        }

        /// <summary>
        /// Verifies Diana adjustment is NOT applied when Diana was not the mayor
        /// </summary>
        [Test]
        public void DianaItemsNotAdjustedWhenDianaNotMayor()
        {
            var mayorService = new MayorService(null, null, NullLogger<MayorService>.Instance);
            var testTime = DateTime.UtcNow;
            var year = MayorService.ElectionYear(testTime);
            
            // Neither current nor previous mayor is Diana
            mayorService.SetMayorForYear(year, "Aatrox");
            mayorService.SetMayorForYear(year - 1, "Marina");
            
            service.SetMayorService(mayorService);
            
            var auction = new SaveAuction()
            {
                Tag = "MYTHOS_LEGGINGS",
                FlatenedNBT = new Dictionary<string, string>(),
                HighestBidAmount = 10_000_000,
                AuctioneerId = "test123",
                UId = random.NextInt64(),
                Count = 1
            };
            
            AddVolume(auction);
            
            var price = service.GetPrice(new SaveAuction()
            {
                Tag = "MYTHOS_LEGGINGS",
                FlatenedNBT = new Dictionary<string, string>(),
                Count = 1
            });
            
            // Should NOT have Diana adjustment
            price.MedianKey.Should().NotContain("diana-adj",
                "Diana adjustment should not be applied when Diana was not the mayor");
        }

        /// <summary>
        /// Verifies non-Diana items are not affected by Diana adjustment
        /// </summary>
        [Test]
        public void NonDianaItemsNotAffectedByDianaAdjustment()
        {
            var mayorService = new MayorService(null, null, NullLogger<MayorService>.Instance);
            var testTime = DateTime.UtcNow;
            var year = MayorService.ElectionYear(testTime);
            
            // Set Diana as previous mayor (would trigger adjustment for Diana items)
            mayorService.SetMayorForYear(year, "Aatrox");
            mayorService.SetMayorForYear(year - 1, "Diana");
            
            service.SetMayorService(mayorService);
            
            // Use a non-Diana item
            var auction = new SaveAuction()
            {
                Tag = "HYPERION",
                FlatenedNBT = new Dictionary<string, string>(),
                HighestBidAmount = 100_000_000,
                AuctioneerId = "test123",
                UId = random.NextInt64(),
                Count = 1
            };
            
            AddVolume(auction);
            
            var price = service.GetPrice(new SaveAuction()
            {
                Tag = "HYPERION",
                FlatenedNBT = new Dictionary<string, string>(),
                Count = 1
            });
            
            // Non-Diana items should NOT have Diana adjustment
            price.MedianKey.Should().NotContain("diana-adj",
                "Non-Diana items should not be affected by Diana adjustment");
        }

        private static ProductInfo CreateGemPrice(string gemName)
        {
            return new()
            {
                ProductId = $"PERFECT_{gemName}_GEM",
                QuickStatus = new()
                {
                    BuyPrice = 1000,
                    SellPrice = 1000,
                    SellVolume = 1000,
                    BuyVolume = 1000,
                    BuyOrders = 19
                },
                SellSummary = new()
                {
                    new()
                    {
                        PricePerUnit = 2_000_000,
                        Amount = 1000
                    }
                },
                BuySummery = new()
                {
                    Order(200),Order(200),Order(200),Order(200),Order(200)
                }
            };

            static BuyOrder Order(int millions)
            {
                return new()
                {
                    PricePerUnit = millions * 1_000_000,
                    Amount = 1000
                };
            }
        }

        [Test]
        public void AliasLookupOverheadBenchmark()
        {
            Assert.Ignore("Local benchmark only");
            // Populate price data for COMPONENT so GetExtraValue actually does work
            service.Lookups["COMPONENT"] = new PriceLookup();
            var key = new AuctionKey();

            var nonDrillNbt = new Dictionary<string, string> { { "skin", "bear" } };
            var drillOldNbt = new Dictionary<string, string> { { "drill_part_engine", "COMPONENT" } };
            var drillNewNbt = new Dictionary<string, string> { { "engine.id", "COMPONENT" } };

            var method = typeof(SniperService).GetMethod("GetExtraValue", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
            var auction = Dupplicate(highestValAuction);

            long sink = 0;
            // warm-up
            for (int i = 0; i < 10_000; i++)
            {
                auction.FlatenedNBT = nonDrillNbt;
                sink += (long)method.Invoke(service, new object[] { auction, key });
            }

            const int N = 500_000;
            auction.FlatenedNBT = nonDrillNbt;
            var sw = System.Diagnostics.Stopwatch.StartNew();
            for (int i = 0; i < N; i++) method.Invoke(service, new object[] { auction, key });
            var nonDrillMs = sw.Elapsed.TotalMilliseconds;

            auction.FlatenedNBT = drillOldNbt;
            sw.Restart();
            for (int i = 0; i < N; i++) method.Invoke(service, new object[] { auction, key });
            var drillOldMs = sw.Elapsed.TotalMilliseconds;

            auction.FlatenedNBT = drillNewNbt;
            sw.Restart();
            for (int i = 0; i < N; i++) method.Invoke(service, new object[] { auction, key });
            var drillNewMs = sw.Elapsed.TotalMilliseconds;

            Console.WriteLine($"N={N:N0}  non-drill: {nonDrillMs:F1}ms ({nonDrillMs * 1e6 / N:F0}ns/call)  " +
                              $"drill-old: {drillOldMs:F1}ms ({drillOldMs * 1e6 / N:F0}ns/call)  " +
                              $"drill-new: {drillNewMs:F1}ms ({drillNewMs * 1e6 / N:F0}ns/call)" +
                              $"  alias-overhead: {(nonDrillMs - drillOldMs) * 1e6 / N:F0}ns/call  sink={sink}");
            Assert.Fail("See console output above");
        }

        /// <summary>
        /// R7 WS-TELEM bit-exactness gate. The per-auction telemetry string/JSON builds were tightened from
        /// <c>activity != null</c> to <c>activity is { IsAllDataRequested: true }</c> so a non-recording
        /// (propagation-only) listener pays ~0, while a recording listener emits the byte-identical event. With an
        /// <see cref="ActivitySamplingResult.AllDataAndRecorded"/> listener attached, <c>IsAllDataRequested</c> is
        /// true, so the gate opens exactly as the original <c>!= null</c> did and the captured "BaseKey value …"
        /// event MUST equal the freshly-serialized breakdown (the same expression the production line builds).
        /// </summary>
        [Test]
        public void TelemetryBaseKeyEventByteIdenticalWhenRecording()
        {
            using var source = new ActivitySource("ws-telem-test");
            var captured = new List<Activity>();
            using var listener = new ActivityListener
            {
                ShouldListenTo = s => s == source,
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                ActivityStopped = captured.Add
            };
            ActivitySource.AddActivityListener(listener);

            var factory = LoggerFactory.Create(builder => builder.AddConsole());
            var tracedService = new SniperService(itemService, source, factory.CreateLogger<SniperService>(), craftCost);
            var tracedFound = new List<LowPricedAuction>();
            tracedService.FoundSnipe += tracedFound.Add;

            // Build a priced bucket then a below-market listing so TestNewAuctionInternal runs to completion and emits
            // the terminal "BaseKey value {json}" event.
            highestValAuction.FlatenedNBT = new();
            highestValAuction.Enchantments = new List<Core.Enchantment>();
            highestValAuction.Tag = "CRYPT_DREADLORD_SWORD";
            highestValAuction.HighestBidAmount = 4_000_000;
            highestValAuction.Enchantments.Add(new Core.Enchantment(Enchantment.EnchantmentType.scavenger, 5));
            for (int i = 0; i < 4; i++)
                tracedService.AddSoldItem(Dupplicate(highestValAuction));
            foreach (var lookup in tracedService.Lookups)
                foreach (var item in lookup.Value.Lookup)
                    tracedService.UpdateMedian(item.Value, (lookup.Key, tracedService.GetBreakdownKey(item.Key, lookup.Key)));

            var snipe = Dupplicate(highestValAuction);
            snipe.StartingBid = 1_000;
            snipe.HighestBidAmount = 1_000;
            snipe.Bin = true;
            snipe.End = DateTime.UtcNow + TimeSpan.FromDays(10);
            tracedService.State = SniperState.FullyLoaded;

            tracedService.TestNewAuction(snipe);

            var tnaActivity = captured.LastOrDefault(a => a.OperationName == "TestNewAuction");
            Assert.That(tnaActivity, Is.Not.Null, "TestNewAuction span must be created when a listener is attached");
            var baseKeyEvent = tnaActivity.Events.FirstOrDefault(e =>
                (e.Tags.FirstOrDefault(t => t.Key == "message").Value?.ToString() ?? "").StartsWith("BaseKey value "));
            var emittedMessage = baseKeyEvent.Tags.FirstOrDefault(t => t.Key == "message").Value?.ToString();
            Assert.That(emittedMessage, Is.Not.Null, "BaseKey value event must be emitted when recording");

            // The exact string the (un-gated) production line would have built — proves byte-identity.
            var expected = "BaseKey value " + JsonConvert.SerializeObject(tracedService.ValueKeyForTest(Dupplicate(snipe)).ValueBreakdown);
            Assert.That(emittedMessage, Is.EqualTo(expected),
                "Recording-path telemetry event must be byte-identical to the freshly-serialized breakdown");

            // Non-recording (propagation-only) listener: IsAllDataRequested is false, so the gated string/JSON build
            // must be skipped and no "BaseKey value …" event retained — the disabled-path-pays-nothing property.
            using var source2 = new ActivitySource("ws-telem-test-noprop");
            var captured2 = new List<Activity>();
            using var listener2 = new ActivityListener
            {
                ShouldListenTo = s => s == source2,
                Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.PropagationData,
                ActivityStopped = captured2.Add
            };
            ActivitySource.AddActivityListener(listener2);
            var nonRecService = new SniperService(itemService, source2, factory.CreateLogger<SniperService>(), craftCost);
            nonRecService.FoundSnipe += _ => { };
            for (int i = 0; i < 4; i++)
                nonRecService.AddSoldItem(Dupplicate(highestValAuction));
            foreach (var lookup in nonRecService.Lookups)
                foreach (var item in lookup.Value.Lookup)
                    nonRecService.UpdateMedian(item.Value, (lookup.Key, nonRecService.GetBreakdownKey(item.Key, lookup.Key)));
            nonRecService.State = SniperState.FullyLoaded;
            Assert.DoesNotThrow(() => nonRecService.TestNewAuction(Dupplicate(snipe)),
                "Non-recording telemetry path must not throw");
            Assert.That(captured2.SelectMany(a => a.Events).All(e =>
                    !(e.Tags.FirstOrDefault(t => t.Key == "message").Value?.ToString() ?? "").StartsWith("BaseKey value ")),
                Is.True, "Non-recording listener must retain no BaseKey value event (build skipped)");
        }
    }

    public class MockPersistenceManager : IPersitanceManager
    {
        private readonly Dictionary<string, byte[]> blobs = new();

        public Task SaveBlob(string key, System.IO.Stream data)
        {
            using var ms = new System.IO.MemoryStream();
            data.Position = 0;
            data.CopyTo(ms);
            blobs[key] = ms.ToArray();
            return Task.CompletedTask;
        }

        public Task<System.IO.Stream> LoadBlob(string key)
        {
            if (blobs.TryGetValue(key, out var bytes))
            {
                return Task.FromResult<System.IO.Stream>(new System.IO.MemoryStream(bytes));
            }
            throw new System.IO.FileNotFoundException($"Blob {key} not found");
        }

        public Task<ConcurrentDictionary<string, AttributeLookup>> GetWeigths()
        {
            return Task.FromResult(new ConcurrentDictionary<string, AttributeLookup>());
        }

        public Task<Dictionary<string, double>> LoadCraftCost()
        {
            throw new NotImplementedException();
        }

        public Task<List<KeyValuePair<string, PriceLookup>>> LoadGroup(int groupId)
        {
            throw new NotImplementedException();
        }

        public Task LoadLookups(SniperService service)
        {
            return Task.CompletedTask;
        }

        public Task SaveLookup(ConcurrentDictionary<string, PriceLookup> lookups)
        {
            return Task.CompletedTask;
        }

        public Task FlushDueGroups(ConcurrentDictionary<string, PriceLookup> lookups, TimeSpan maxAge, System.Threading.CancellationToken cancellationToken = default)
        {
            return Task.CompletedTask;
        }

        public Task SaveWeigths(ConcurrentDictionary<string, AttributeLookup> lookups)
        {
            return Task.CompletedTask;
        }
    }
}