using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Linq;
using System.Threading.Tasks;
using Coflnet.Sky.Core;
using Coflnet.Sky.Core.Services;
using Coflnet.Sky.Sniper.Services;
using AwesomeAssertions;
using MessagePack;
using Microsoft.Extensions.Logging.Abstractions;
using Newtonsoft.Json;
using NUnit.Framework;
using static Coflnet.Sky.Core.Enchantment;

namespace Coflnet.Sky.Sniper.Models;

public class AuctionkeyTests
{
    private SniperService service = null!;
    private HypixelItemService itemService = null!;
    [SetUp]
    public void Setup()
    {
        // Non-null logger: HypixelItemService.GetSlotCostSync has a `Random < 0.05` `_logger.LogWarning` for an
        // unavailable slot that is *not* null-guarded, so a null logger throws an NRE which its own catch swallows —
        // silently dropping the slot from `unavailable` ~5% of the time and flaking the gemstone tests. Prod always
        // injects a logger; mirror that here. (Upstream fix: make that call `_logger?.LogWarning`.)
        itemService = new HypixelItemService(null, NullLogger<HypixelItemService>.Instance);
        service = new SniperService(itemService, null, NullLogger<SniperService>.Instance, null);
    }

    [Test]
    public void SkinsWithValue()
    {
        var withSkin = new AuctionKey()
        {
            Reforge = ItemReferences.Reforge.Any,
            Enchants = new List<Enchant>().AsReadOnly(),
            Modifiers = new(new List<KeyValuePair<string, string>>() { new("skin", "1"), new("exp", "6") }),
            Tier = Tier.LEGENDARY
        };
        var withoutSkin = new AuctionKey()
        {
            Reforge = ItemReferences.Reforge.Any,
            Enchants = new List<Enchant>().AsReadOnly(),
            Modifiers = new(new List<KeyValuePair<string, string>>() { new("exp", "6") }),
            Tier = Tier.LEGENDARY
        };
        var exp = new SniperService.RankElem(new KeyValuePair<string, string>("exp", "6"), 6);
        var value = new List<SniperService.RankElem>() { new(new KeyValuePair<string, string>("skin", "1"), 0), exp };
        var emtpyValue = new List<SniperService.RankElem>() { exp };
        var similarity = withoutSkin.Similarity(withSkin, service, value, emtpyValue);
        Assert.That(0, Is.GreaterThan(similarity));
    }

    [Test]
    public void DifferentModifiersDecrease()
    {
        var key = new AuctionKey();
        var keyB = new AuctionKey() { Modifiers = new List<KeyValuePair<string, string>>() { new("test", "test") }.AsReadOnly() };
        // by default reforge and tier match
        Assert.That(key.Similarity(key), Is.GreaterThan(keyB.Similarity(key)));
    }
    [Test]
    public void SameModsMatch()
    {
        var key = new AuctionKey() { Modifiers = new List<KeyValuePair<string, string>>() { new("test", "test") }.AsReadOnly() };
        var keyB = new AuctionKey() { Modifiers = new List<KeyValuePair<string, string>>() { new("test", "test") }.AsReadOnly() };
        // by default reforge and tier match
        Assert.That(key.Similarity(key), Is.EqualTo(keyB.Similarity(key)));
    }
    [Test]
    public void SameModsDecreaseFurther()
    {
        var key = new AuctionKey() { Modifiers = new List<KeyValuePair<string, string>>() { new("mending", "1"), new("veteran", "1") }.AsReadOnly() };
        var further = new AuctionKey() { Modifiers = new List<KeyValuePair<string, string>>() { new("dominance", "1"), new("veteran", "1") }.AsReadOnly() };
        var closer = new AuctionKey() { Modifiers = new List<KeyValuePair<string, string>>() { new("mending", "4"), new("veteran", "4") }.AsReadOnly() };
        // by default reforge and tier match
        Assert.That(key.Similarity(closer), Is.GreaterThan(key.Similarity(further)));
    }
    [Test]
    public void PreferMatchingKind()
    {
        var key = new AuctionKey() { Modifiers = new List<KeyValuePair<string, string>>() { new("test", "test") }.AsReadOnly() };
    }
    [Test]
    public void NoModsNoError()
    {
        var key = new AuctionKey() { Modifiers = new List<KeyValuePair<string, string>>().AsReadOnly() };
        var keyB = new AuctionKey() { Modifiers = new List<KeyValuePair<string, string>>().AsReadOnly() };
        // by default reforge and tier match
        Assert.That(key.Similarity(key), Is.EqualTo(keyB.Similarity(key)));
    }

    [Test]
    public void DifferentEnchantsDecrease()
    {
        var key = new AuctionKey();
        var keyB = new AuctionKey() { Enchants = new List<Enchant>() { new Enchant() { Lvl = 1, Type = EnchantmentType.angler } }.AsReadOnly() };
        // by default reforge and tier match
        Assert.That(key.Similarity(key), Is.GreaterThan(keyB.Similarity(key)), "extra enchants should decrease");
    }
    [Test]
    public void RecombCadyRelicLbinSimilarity()
    {
        // the issue likely has something to do with enrichments, TODO: add enrichments
        var auctionA = new SaveAuction() { FlatenedNBT = new(), Tag = "CANDY_RELIC", Tier = Tier.LEGENDARY, Category = Category.ACCESSORIES };
        var b = SniperServiceTests.Dupplicate(auctionA);
        b.FlatenedNBT.Add("rarity_upgrades", "1");
        b.Tier = Tier.MYTHIC;
        var keyA = service.KeyFromSaveAuction(auctionA);
        var keyB = service.KeyFromSaveAuction(b);
        Assert.That(keyA.Similarity(keyB), Is.LessThan(keyA.Similarity(keyA)));
    }
    [Test]
    public void IncludesLavaShellNecklaceSpecialAttribs()
    {
        var auction = new SaveAuction()
        {
            Tag = "LAVA_SHELL_NECKLACE",
            FlatenedNBT = new() { { "lifeline", "1" }, { "mana_regeneration", "1" } },
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(2, Is.EqualTo(key.Modifiers.Count));
        Assert.That(key.Modifiers.Any(x => x.Key == "lifeline" && x.Value == "1"));
    }
    [Test]
    public void IncludesLavaShellNecklaceSpecialAttribCombo()
    {
        var auction = new SaveAuction()
        {
            Tag = "LAVA_SHELL_NECKLACE",
            FlatenedNBT = new() { { "lifeline", "1" }, { "mana_pool", "1" } },
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(2, Is.EqualTo(key.Modifiers.Count));
    }
    [Test]
    public void IgnoresBadEnchants()
    {
        var key = new AuctionKey()
        {
            Reforge = ItemReferences.Reforge.Any,
            Enchants = new List<Enchant>() { new() { Type = EnchantmentType.execute, Lvl = 8 } }.AsReadOnly(),
            Modifiers = new(new List<KeyValuePair<string, string>>())
        };
        System.Console.WriteLine(key);
        var auction = new SaveAuction()
        {
            Enchantments = new() {
                new() { Level = 6, Type = EnchantmentType.luck },
                 new() { Level = 8, Type = EnchantmentType.execute }
             }
        };
        // by default reforge and tier match
        Assert.That(key, Is.EqualTo(service.KeyFromSaveAuction(auction)));
    }
    [Test]
    public async Task UnlockedSlotsVsLegianSimilarity()
    {
        await itemService.GetItemsAsync();
        var baseAuction = new SaveAuction()
        {
            Enchantments = new() { new(EnchantmentType.ultimate_legion, 5) },
            FlatenedNBT = new() { { "rarity_upgrades", "1" }, { "unlocked_slots", "UNIVERSAL_0" } },
            Tier = Tier.MYTHIC
        };
        var targetAuction = new SaveAuction()
        {
            Enchantments = new() { new(EnchantmentType.ultimate_legion, 5) },
            FlatenedNBT = new() { { "rarity_upgrades", "1" } },
            Tier = Tier.MYTHIC
        };
        var badAuction = new SaveAuction()
        {
            Enchantments = new() { new(EnchantmentType.growth, 5) },
            FlatenedNBT = new() { { "rarity_upgrades", "1" } },
            Tier = Tier.MYTHIC
        };
        var originkey = service.KeyFromSaveAuction(baseAuction);
        var targetKey = service.KeyFromSaveAuction(targetAuction);
        var badKey = service.KeyFromSaveAuction(badAuction);
        // by default reforge and tier match
        Assert.That(originkey.Similarity(targetKey), Is.GreaterThan(originkey.Similarity(badKey)));
    }
    [TestCase("SILENT_DEATH", "GEMSTONE_GAUNTLET")]
    [TestCase("ZOMBIE_KNIGHT_SWORD", "ASPECT_OF_THE_END")]
    public async Task ScavengerRemovedForDungeon(string dropOn, string keepOn)
    {
        await itemService.GetItemsAsync();
        var baseAuction = new SaveAuction()
        {
            Enchantments = new() { new(EnchantmentType.scavenger, 5) },
            FlatenedNBT = new(),
            Tier = Tier.MYTHIC,
            Tag = dropOn
        };
        var key = service.ValueKeyForTest(baseAuction);
        Assert.That(key.Key.Enchants.Count, Is.EqualTo(0));
        key.ValueBreakdown.Should().BeEmpty();
        baseAuction.Tag = keepOn;
        key = service.ValueKeyForTest(baseAuction);
        Assert.That(1, Is.EqualTo(key.Key.Enchants.Count));
    }

    [TestCase(27245497.6f, "0.6")]
    [TestCase(25358790f, "0.6")]
    public void Lvl103isNotbucket0(float exp, string bucket)
    {
        var dragon = new SaveAuction()
        {
            Enchantments = [],
            FlatenedNBT = new() { { "exp", exp.ToString() }, { "candyUsed", "0" } },
            Tag = "PET_GOLDEN_DRAGON"
        };
        var key = service.KeyFromSaveAuction(dragon);
        Assert.That(key.Modifiers.First(m => m.Key == "candyUsed").Value, Is.EqualTo("0"));
        Assert.That(key.Modifiers.First(m => m.Key == "exp").Value, Is.EqualTo(bucket));
    }
    [Test]
    public void LogsCutGroupAt200k()
    {
        var splitter = new SaveAuction()
        {
            Enchantments = [],
            FlatenedNBT = new() { { "logs_cut", "200000" } },
            Tag = "FIGSTONE_AXE"
        };
        var key = service.ValueKeyForTest(splitter);
        Assert.That(key.Key.Modifiers.First(m => m.Key == "logs_cut").Value, Is.EqualTo("200k"));
        Assert.That(key.ValueBreakdown.First().Value, Is.EqualTo(8_000_000));
        splitter.FlatenedNBT["logs_cut"] = "150000";
        key = service.ValueKeyForTest(splitter);
        // gets ignored
        Assert.That(key.Key.Modifiers.Any(m => m.Key == "logs_cut"), Is.False);
        Assert.That(key.ValueBreakdown, Is.Empty);
    }

    /// <summary>
    /// Slots only accessible when converting to another item are usually not worth it
    /// and almost never reach high enough volume
    /// </summary>
    /// <returns></returns>
    [Test]
    public async Task RemovesUnaccessibleUnlockedSlots()
    {
        await itemService.GetItemsAsync();
        var baseAuction = new SaveAuction()
        {
            Tag = "POWER_WITHER_CHESTPLATE",
            Enchantments = new() { new(EnchantmentType.ultimate_legion, 5) },
            FlatenedNBT = new() { { "unlocked_slots", "COMBAT_0,DEFENSIVE_0,JASPER_0,SAPPHIRE_0" } },
            Tier = Tier.MYTHIC
        };
        var key = service.KeyFromSaveAuction(baseAuction);
        key.Modifiers.First().Value.Should().NotContain("SAPPHIRE_0");
    }

    /// <summary>The first parse fills the modifier value cache, later ones are served from it; both have to give the same key</summary>
    [TestCase("COMBAT_0,SAPPHIRE_0", "COMBAT_0")]
    [TestCase("SAPPHIRE_0", null)]
    [TestCase("JASPER_0,COMBAT_0", "JASPER_0,COMBAT_0")]
    public async Task UnavailableSlotsAreRemovedOnEveryParse(string unlocked, string expected)
    {
        await itemService.GetItemsAsync();
        SetBazaarPrice("FLAWLESS_RUBY_GEM", 1_000_000); // slots worth less than 500k are dropped
        var auction = new SaveAuction()
        {
            Tag = "POWER_WITHER_CHESTPLATE",
            Enchantments = new(),
            FlatenedNBT = new() { { "unlocked_slots", unlocked } },
            Tier = Tier.LEGENDARY
        };
        for (int parse = 0; parse < 2; parse++)
        {
            var key = service.ValueKeyForTest(auction);
            key.Key.Modifiers.FirstOrDefault(m => m.Key == "unlocked_slots").Value.Should().Be(expected);
            key.ValueBreakdown.Count(v => v.Modifier.Key == "unlocked_slots").Should().Be(expected == null ? 0 : 1);
        }
    }

    [Test]
    public async Task CombineGemstoneSlotsWithUnlocked()
    {
        await itemService.GetItemsAsync();
        var baseAuction = new SaveAuction()
        {
            Tag = "DIVAN_BOOTS",
            Enchantments = new(),
            FlatenedNBT = new() { { "gemstone_slots", "1" } },
            ItemCreatedAt = new DateTime(2021, 1, 1),
            Tier = Tier.MYTHIC
        };
        var key = service.KeyFromSaveAuction(baseAuction);
        Assert.That(key.Modifiers, Is.EqualTo(new KeyValuePair<string, string>[] { new("unlocked_slots", "AMBER_0") }));
    }

    [Test]
    public async Task SlotsLoadableOnStarredShadowAssasisn()
    {
        await itemService.GetItemsAsync();
        SetBazaarPrice("FINE_JASPER_GEM", 80_000);
        var baseAuction = new SaveAuction()
        {
            Tag = "SHADOW_ASSASSIN_HELMET", // its stored without starred prefix
            Enchantments = new(),
            FlatenedNBT = new() { { "unlocked_slots", "COMBAT_0,JASPER_0" } },
            ItemCreatedAt = new DateTime(2022, 1, 1),
            Tier = Tier.MYTHIC
        };
        var key = service.ValueKeyForTest(baseAuction);
        key.Key.Modifiers.Should().BeEquivalentTo(new KeyValuePair<string, string>[] { new("unlocked_slots", "COMBAT_0,JASPER_0") });
    }

    [Test]
    public void ShinyOnlyOnChestPlateAndHyperion()
    {
        var auction = new SaveAuction()
        {
            Tag = "POWER_WITHER_CHESTPLATE",
            FlatenedNBT = new() { { "is_shiny", "1" } },
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(1, Is.EqualTo(key.Modifiers.Count));
        Assert.That(key.Modifiers.Any(x => x.Key == "is_shiny" && x.Value == "1"));
        auction.Tag = "HYPERION";
        key = service.KeyFromSaveAuction(auction);
        Assert.That(1, Is.EqualTo(key.Modifiers.Count));
        Assert.That(key.Modifiers.Any(x => x.Key == "is_shiny" && x.Value == "1"));
        auction.Tag = "POWER_WITHER_HELMET";
        key = service.KeyFromSaveAuction(auction);
        Assert.That(1, Is.EqualTo(key.Modifiers.Count));
        Assert.That(key.Modifiers.Any(x => x.Key == "is_shiny" && x.Value == "1"));
        auction.Tag = "POWER_WITHER_LEGGINGS";
        key = service.KeyFromSaveAuction(auction);
        Assert.That(0, Is.EqualTo(key.Modifiers.Count));
        auction.Tag = "POWER_DIAMOND_HELMET";
        key = service.KeyFromSaveAuction(auction);
        Assert.That(0, Is.EqualTo(key.Modifiers.Count));
    }

    [Test]
    public void HigherExpIsFurther()
    {
        AuctionKey originkey = CreateFromExp("1");
        var closerKey = CreateFromExp("0");
        var furtherKey = CreateFromExp("3");
        var closerValue = originkey.Similarity(closerKey);
        System.Console.WriteLine("computing");
        Assert.That(closerValue, Is.GreaterThan(originkey.Similarity(furtherKey)));

        static AuctionKey CreateFromExp(string amount)
        {
            return new AuctionKey(null, ItemReferences.Reforge.Any, new() { new("exp", amount) }, Tier.UNKNOWN, 1);
        }
    }

    [TestCase("SWORD", EnchantmentType.ender_slayer, 6, true)]
    [TestCase("ATOMSPLIT_KATANA", EnchantmentType.ender_slayer, 6, false)]
    [TestCase("SWORD", EnchantmentType.ender_slayer, 7, false)]
    public void EnderSlayer6IgnoredOnEverythingExceptKatana(string tag, Core.Enchantment.EnchantmentType type, byte level, bool shouldIgnore)
    {
        var auction = new SaveAuction()
        {
            Tag = tag,
            Enchantments = new() { new(type, level) },
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(shouldIgnore, Is.EqualTo(key.Enchants.Count == 0));
    }

    [Test]
    public void UsesLvl5PriceForManaEnchants()
    {
        SetBazaarPrice("ENCHANTMENT_MANA_VAMPIRE_5", 1_000_000);
        SetBazaarPrice("ENCHANTMENT_MANA_VAMPIRE_10", 1);
        SetBazaarPrice("ENCHANTMENT_MANA_VAMPIRE_1", 200_000);
        var auction = new SaveAuction()
        {
            Tag = "SWORD",
            Enchantments = new() { new(EnchantmentType.mana_vampire, 10) },
        };
        var key = service.ValueKeyForTest(auction);
        Assert.That(key.ValueBreakdown.First().Value, Is.EqualTo(32_000_000));
    }

    [TestCase(0)]
    [TestCase(1)]
    [TestCase(2)]
    [TestCase(3)]
    [TestCase(4)]
    [TestCase(5)]
    public void CheckTierBoostNotDropped(int level)
    {
        var auction = new SaveAuction()
        {
            Tag = "PET_SCATHA",
            Tier = Tier.LEGENDARY,
            FlatenedNBT = new() { { "heldItem", "PET_ITEM_TIER_BOOST" },
                                {"candyUsed", "0"} },
        };
        var key = service.KeyFromSaveAuction(auction, level);
        var modifierList = key.Modifiers;
        // a tier boosted pet is its own bucket: displayed tier plus petItem=TIER_BOOST, at every drop level
        Assert.That(modifierList.Count(x => x.Key == SniperService.PetItemKey && x.Value == SniperService.TierBoostShorthand), Is.EqualTo(1), "Tier boost should be in modifiers");
        Assert.That(key.Tier, Is.EqualTo(Tier.LEGENDARY), "Tier should stay the displayed tier when tier boost is present");
        Assert.That(modifierList.Any(x => x.Value == "0" && x.Key == "candyUsed"));
    }

    [TestCase(0, 0)]
    [TestCase(1, 1)]
    [TestCase(2, 1)]
    public void NormalizedCandy(int amount, int target)
    {
        var auction = new SaveAuction()
        {
            Tag = "PET_SCATHA",
            FlatenedNBT = new() { { "heldItem", "PET_ITEM_TIER_BOOST" },
                                {"candyUsed", amount.ToString()} },
        };
        var modifierList = service.KeyFromSaveAuction(auction).Modifiers;
        Assert.That(modifierList.Any(x => x.Value == target.ToString() && x.Key == "candyUsed"));
    }

    [Test]
    public void CheckFishingSpeedAttributeInclude()
    {
        var auction = new SaveAuction()
        {
            Tag = "FISHING_ROD",
            FlatenedNBT = new() { { "fishing_speed", "9" } },
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(key.Modifiers.Any(x => x.Value == "9" && x.Key == "fishing_speed"));
    }

    [Test]
    public void LowLevelPetDifference()
    {
        var auctionHigh = new SaveAuction()
        {
            Tag = "PET_SCATHA",
            FlatenedNBT = new() { { "exp", "1500000" },
                                {"candyUsed", "0"} },
        };
        var auction = new SaveAuction()
        {
            Tag = "PET_SCATHA",
            FlatenedNBT = new() { { "exp", "100000" },
                                {"candyUsed", "0"} },
        };
        var keyHigh = service.KeyFromSaveAuction(auctionHigh);
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(-3, Is.GreaterThan(keyHigh.Similarity(key)), $"{keyHigh}\n{key}");
    }

    [Test]
    public void HigherEditionIsCloser()
    {
        var auction = new SaveAuction()
        {
            Tag = "PET_SCATHA",
            FlatenedNBT = new() { { "edition", "1" } },
        };
        var key = service.KeyFromSaveAuction(auction);
        var auction2 = new SaveAuction()
        {
            Tag = "PET_SCATHA",
            FlatenedNBT = new() { { "edition", "2000" } },
        };
        var key2 = service.KeyFromSaveAuction(auction2);
        var noEdition = new SaveAuction()
        {
            Tag = "PET_SCATHA",
            FlatenedNBT = new(),
        };
        var key3 = service.KeyFromSaveAuction(noEdition);
        var similarity = key3.Similarity(key2);
        var lessSimilar = key3.Similarity(key);
        Assert.That(similarity, Is.GreaterThan(lessSimilar));
    }

    [Test]
    public void RunesAppart()
    {
        var clean = CreateFromLevel("0");
        clean = new AuctionKey() { Modifiers = AuctionKey.EmptyModifiers };

        var lvl1 = CreateFromLevel("1");
        var lvl2 = CreateFromLevel("2");

        Assert.That(clean.Similarity(lvl1), Is.GreaterThan(clean.Similarity(lvl2)));
        static AuctionKey CreateFromLevel(string amount)
        {
            return new AuctionKey(null, ItemReferences.Reforge.Any, new() { new("DRAGON", amount) }, Tier.EPIC, 1);
        }
    }
    [Test]
    public async Task IncludeRuneLevelsOnRunes()
    {
        await service.Init();
        var auction = new SaveAuction()
        {
            Tag = "RUNE_SNOW",
            FlatenedNBT = new() { { "RUNE_SNOW", "3" } },
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(key.Modifiers.Any(x => x.Value == "3" && x.Key == "RUNE_SNOW"));
        auction.Tag = "ARMOR";
        key = service.KeyFromSaveAuction(auction);
        Assert.That(key.Modifiers.Count, Is.EqualTo(0), "Ignore valueless rune on armor");
    }

    [Test]
    public void EnderDragonAppart()
    {
        var clean = CreateFromExp("0", true);
        //clean.Modifiers.Clear();

        var lvl1 = CreateFromExp("1", true);
        var lvl2 = CreateFromExp("0", false);

        var simValue = clean.Similarity(lvl1);
        System.Console.WriteLine(simValue);

        Assert.That(simValue, Is.GreaterThan(clean.Similarity(lvl2)));
        static AuctionKey CreateFromExp(string amount, bool boost)
        {
            if (boost)
            {
                return new AuctionKey(null, ItemReferences.Reforge.Any, new() { new("exp", amount), new(SniperService.PetItemKey, SniperService.TierBoostShorthand) }, Tier.EPIC, 1);
            }
            return new AuctionKey(null, ItemReferences.Reforge.Any, new() { new("exp", amount) }, Tier.EPIC, 1); ;
        }
    }

    [Test]
    public void PickaxeEfficiency()
    {
        var clean = Create();

        var close = Create();
        close = new() { Tier = Tier.SPECIAL };
        var far = Create();
        far = far.WithEnchants(new List<Enchant>() { new() { Type = EnchantmentType.efficiency, Lvl = 10 } });

        var simValue = clean.Similarity(close);
        System.Console.WriteLine(simValue);

        Assert.That(simValue, Is.GreaterThan(clean.Similarity(far)));
        static AuctionKey Create()
        {
            return new AuctionKey(new(), ItemReferences.Reforge.Any, new(), Tier.VERY_SPECIAL, 1);
        }
    }

    static AuctionKey CreateWithEnchant(Core.Enchantment.EnchantmentType type, byte level)
    {
        var key = new AuctionKey(new(){new Enchant(){
                    Type = type,
                    Lvl = level
                }}, ItemReferences.Reforge.Any, null, Tier.EPIC, 1);
        return key;
    }

    [Test]
    public void SameEnchantIsCloser()
    {
        var baseKey = CreateWithEnchant(EnchantmentType.ultimate_legion, 5);

        var closer = CreateWithEnchant(EnchantmentType.ultimate_legion, 4);
        var lvl2 = CreateWithEnchant(EnchantmentType.ultimate_duplex, 4);

        var simValue = baseKey.Similarity(closer);
        System.Console.WriteLine(simValue);

        Assert.That(simValue, Is.GreaterThan(baseKey.Similarity(lvl2)));
    }
    [Test]
    public void LowerEnchantIsCloser()
    {
        var baseKey = CreateWithEnchant(EnchantmentType.ultimate_legion, 5);

        var closer = CreateWithEnchant(EnchantmentType.ultimate_legion, 4);
        var lvl2 = CreateWithEnchant(EnchantmentType.ultimate_legion, 6);

        var simValue = baseKey.Similarity(closer);
        System.Console.WriteLine(simValue);

        Assert.That(simValue, Is.GreaterThan(baseKey.Similarity(lvl2)));
    }

    [Test]
    public void SameValuableEnchantIsCloser()
    {
        var differentEnchants = new List<Enchant>(){
                new Enchant(){
                    Type = EnchantmentType.luck,
                    Lvl = 6
                },
                new Enchant(){
                    Type = EnchantmentType.critical,
                    Lvl = 6
                }
            };

        var baseKey = CreateWithEnchant(EnchantmentType.ultimate_legion, 5);
        //   baseKey.Enchants.AddRange(differentEnchants); TODO REMOVE

        var closer = CreateWithEnchant(EnchantmentType.ultimate_legion, 5);

        var lvl2 = CreateWithEnchant(EnchantmentType.ultimate_duplex, 5);
        //   lvl2.Enchants.AddRange(differentEnchants);

        var simValue = baseKey.Similarity(closer);
        System.Console.WriteLine(simValue);

        Assert.That(simValue, Is.GreaterThan(baseKey.Similarity(lvl2)));
    }

    [Test]
    public void TakeAttributeCombo()
    {
        var auction = new SaveAuction()
        {
            Tag = "MOLTEN_CLOAK",
            FlatenedNBT = new() { { "dominance", "2" },
                                {"mending", "2"} },
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(2, Is.EqualTo(key.Modifiers.Count));
        Assert.That(key.Modifiers.Any(x => x.Key == "dominance" && x.Value == "2"));
    }

    [TestCase("ANYTHING", 1)]
    [TestCase("CASHMERE_JACKET", 0)]
    public void DropColorOnCashmereJacket(string tag, int expected)
    {
        var auction = new SaveAuction()
        {
            Tag = tag,
            FlatenedNBT = new() { { "color", "01:01:01" } },
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(expected, Is.EqualTo(key.Modifiers.Count));
    }

    [Test]
    public void SpecialItemCombo()
    {
        var auction = new SaveAuction()
        {
            Tag = "RANDOM_CLOAK",
            FlatenedNBT = new() { { "lifeline", "1" },
                                {"mana_pool", "2"} },
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(1, Is.EqualTo(key.Modifiers.Count));
        auction.Tag = "TERROR_LEGGINGS";
        key = service.KeyFromSaveAuction(auction);
        Assert.That(2, Is.EqualTo(key.Modifiers.Count));
    }

    [Test]
    public void IngoreUltWiseOnGauntlet()
    {
        var auction = new SaveAuction()
        {
            Enchantments = new() { new(EnchantmentType.ultimate_wise, 5) },
            FlatenedNBT = new() { { "rarity_upgrades", "1" } },
            Tier = Tier.MYTHIC,
            Tag = "DEMONLORD_GAUNTLET"
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(0, Is.EqualTo(key.Enchants.Count));
    }

    [Test]
    public void InclusedsEfficiency10()
    {
        var auction = new SaveAuction()
        {
            Enchantments = new() { new(EnchantmentType.efficiency, 10) },
            Tag = "DEMONLORD_GAUNTLET"
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(1, Is.EqualTo(key.Enchants.Count));
    }

    [Test]
    public void ExcludesPower6()
    {
        var auction = new SaveAuction()
        {
            Enchantments = new() { new(EnchantmentType.power, 6) },
            Tag = "DEMONLORD_GAUNTLET"
        };
        var key = service.KeyFromSaveAuction(auction);
        Assert.That(0, Is.EqualTo(key.Enchants.Count));
    }

    [Test]
    public void DeseralisedMatch()
    {
        var json = "{\"Enchants\":[{\"Type\":\"cultivating\",\"Lvl\":8}],\"Reforge\":\"Any\",\"Modifiers\":[{\"Key\":\"rarity_upgrades\",\"Value\":\"1\"}],\"Tier\":\"MYTHIC\",\"Count\":1}";
        var deserilaizedKey = JsonConvert.DeserializeObject<AuctionKey>(json);
        var originalKey = new AuctionKey(new() { new() { Type = EnchantmentType.cultivating, Lvl = 8 } }, ItemReferences.Reforge.Any, new() { new("rarity_upgrades", 1.ToString()) }, Tier.MYTHIC, 1);
        var key = MessagePackSerializer.Deserialize<AuctionKey>(MessagePackSerializer.Serialize(originalKey));
        Assert.That(key, Is.EqualTo(deserilaizedKey), JsonConvert.SerializeObject(key));
        Assert.That(key, Is.EqualTo(originalKey));
        Assert.That(key.GetHashCode(), Is.EqualTo(deserilaizedKey.GetHashCode()));
        Assert.That(key.GetHashCode(), Is.EqualTo(originalKey.GetHashCode()));
    }

    [Test]
    public void IncludesFarmingForDummies()
    {
        var auction = new SaveAuction()
        {
            FlatenedNBT = new() { { "farming_for_dummies_count", "5" } },
            Tag = "FARMING_DUMMIES"
        };
        SetBazaarPrice("FARMING_FOR_DUMMIES", 1_000_000);
        var key = service.ValueKeyForTest(auction);
        Assert.That(key.ValueBreakdown.First().Value, Is.EqualTo(5_000_000));
    }
    [Test]
    public void IncludeDivanPowderCoating()
    {
        var auction = new SaveAuction()
        {
            FlatenedNBT = new() { { "divan_powder_coating", "1" }, {"unlocked_slots", "AMBER_0,AMBER_1,JADE_0,JADE_1,TOPAZ_0"},
            {"JADE_1", "PERFECT"},{"JADE_0", "PERFECT"},{"AMBER_0", "PERFECT"},{"AMBER_1", "PERFECT"},{"TOPAZ_0", "PERFECT"},
            {"rarity_upgrades", "1"} },
            Tag = "DIVAN_BOOTS",
            Reforge = ItemReferences.Reforge.jaded
        };
        SetBazaarPrice("DIVAN_POWDER_COATING", 100_000_001);
        SetBazaarPrice("PERFECT_AMBER_GEM", 20_000_001);
        SetBazaarPrice("PERFECT_JADE_GEM", 40_000_001);
        SetBazaarPrice("PERFECT_TOPAZ_GEM", 40_000_001);
        SetBazaarPrice("RECOMBOBULATOR_3000", 10_000_000);
        var key = service.ValueKeyForTest(auction);
        Assert.That(key.ValueBreakdown.First().Value, Is.EqualTo(100_000_001));
    }
    [Test]
    public void ValuesExpertiseCorrectly()
    {
        var auction = new SaveAuction()
        {
            FlatenedNBT = new() { { "expertise_kills", "11000" } },
            Enchantments = new() { new(EnchantmentType.expertise, 9) },
            Tag = "S"
        };
        SetBazaarPrice("ENCHANTMENT_EXPERTISE_1", 4_000_000);
        var key = service.ValueKeyForTest(auction);
        Assert.That(key.ValueBreakdown.First().Value, Is.EqualTo(17_500_000), JsonConvert.SerializeObject(key.ValueBreakdown));
    }
    [Test]
    public void BlocksBrokenUsedInsteadOfEfficiencyOnPromisingAxe()
    {
        var auction = new SaveAuction()
        {
            FlatenedNBT = new() { { "blocksBroken", "21000" } },
            Enchantments = new() { new(EnchantmentType.expertise, 9) },
            Tag = "S"
        };
        var key = service.ValueKeyForTest(auction);
        key.ValueBreakdown.First().Value.Should().Be(2_000_000);
        key.ValueBreakdown.First().Modifier.Key.Should().Be("blocksBroken");
        key.ValueBreakdown.Count.Should().Be(2);
    }
    [TestCase(100_020_000, 201_000_000)]
    [TestCase(1_000_000_000, 2001_000_000)]
    public void CollectedCoinsScaleExponentially(int value, long valuation)
    {
        var auction = new SaveAuction()
        {
            FlatenedNBT = new() { { "collected_coins", value.ToString() } },
        };
        var key = service.ValueKeyForTest(auction);
        key.ValueBreakdown.First().Value.Should().Be(valuation);
    }
    [Test]
    public async Task DropEnchantmentsFromBundle()
    {
        await itemService.GetItemsAsync();
        var auction = new SaveAuction()
        {
            FlatenedNBT = new(),
            Enchantments = new() { new(EnchantmentType.ultimate_the_one, 4) },
            ItemName = "Enchanted Book Bundle",
            Tag = "ENCHANTED_BOOK_BUNDLE_THE_ONE"
        };
        var key = service.ValueKeyForTest(auction);
        key.Key.Enchants.Count.Should().Be(0);
    }
    [Test]
    public async Task DropDefaultColor()
    {
        await itemService.GetItemsAsync();
        var auction = new SaveAuction()
        {
            FlatenedNBT = new() { { "color", "0:0:255" } },
            Tag = "LAPIS_ARMOR_LEGGINGS"
        };
        var key = service.ValueKeyForTest(auction);
        key.Key.Modifiers.Count.Should().Be(0);
    }
    [Test]
    public void DropColorIfDyeItem()
    {
        var auction = new SaveAuction()
        {
            FlatenedNBT = new() { { "color", "0:0:255" }, { "dye_item", "TEST" } },
            Tag = "LAPIS_ARMOR_LEGGINGS"
        };
        SetBazaarPrice("TEST", 200_000);
        var key = service.ValueKeyForTest(auction);
        key.Key.Modifiers.Count.Should().Be(0);
    }
    [Test]
    public void DropWitherEnchantIfExpensiveItem()
    {
        var sample = new SaveAuction()
        {
            FlatenedNBT = new(),
            HighestBidAmount = 152_000_000,
            Tag = "GIANT_SWORD"
        };
        service.AddSoldItem(sample.Dupplicate());
        service.AddSoldItem(sample.Dupplicate());
        service.AddSoldItem(sample.Dupplicate());
        service.AddSoldItem(sample.Dupplicate());
        service.AddSoldItem(sample.Dupplicate());

        var auction = new SaveAuction()
        {
            FlatenedNBT = new() { { "upgrade_level", "5" } },
            Reforge = ItemReferences.Reforge.withered,
            Tag = "GIANT_SWORD"
        };
        SetBazaarPrice("WITHER_BLOOD", 1_600_000);
        var key = service.ValueKeyForTest(auction);
        key.Key.Reforge.Should().Be(ItemReferences.Reforge.Any);
    }
    [Test]
    public async Task ValueEstimateForCrimsonStars()
    {
        await service.Init();
        var auction = new SaveAuction()
        {
            Tag = "CRIMSON_BOOTS",
            FlatenedNBT = new() { { "rarity_upgrades", "1" }, { "hpc", "10" }, { "unlocked_slots", "COMBAT_0,COMBAT_1" }, { "upgrade_level", "10" }, { "veteran", "5" }, { "dominance", "4" }, { "color", "230:83:0" }, { "cc", "1" } },
            Tier = Tier.MYTHIC,
            Reforge = ItemReferences.Reforge.ancient
        };
        SetBazaarPrice("ESSENCE_CRIMSON", 1_900);
        SetBazaarPrice("RECOMBOBULATOR_3000", 8_000_000);
        SetBazaarPrice("HEAVY_PEARL", 50_000);
        SetBazaarPrice("FLAWLESS_JASPER_GEM", 6_000_000);
        SetBazaarPrice("FLAWLESS_SAPPHIRE_GEM", 1_800_000);
        SetBazaarPrice("FLAWLESS_RUBY_GEM", 1_500_000);
        SetBazaarPrice("FLAWLESS_AMETHYST_GEM", 2_000_000);

        var key = service.ValueKeyForTest(auction);
        key.Key.Reforge.Should().Be(ItemReferences.Reforge.Any);
        key.Key.Enchants.Count.Should().Be(0);
        key.ValueBreakdown.Should().Contain([
            new (new KeyValuePair<string,string>("veteran",   "5"), 57000000),
            new (new KeyValuePair<string,string>("dominance", "4"), 53800000),
            new (new KeyValuePair<string,string>("unlocked_slots", "COMBAT_0,COMBAT_1"), 23100000),
            new (new KeyValuePair<string,string>("upgrade_level", "10"), 1504500),]);
    }

    [TestCase("SKELETON_MASTER_CHESTPLATE", true)]
    [TestCase("HYPERION", false)]
    public void DropEnchantsOnSkeletonMaster(string tag, bool shouldKeep)
    {
        var auction = new SaveAuction()
        {
            Tag = tag,
            Enchantments = new() { new(EnchantmentType.ultimate_legion, 5) },
            FlatenedNBT = new() {
                { "baseStatBoostPercentage", "50" },
                { "item_tier", "10" } },
        };
        var key = service.KeyFromSaveAuction(auction);
        var itemTier = key.Modifiers.FirstOrDefault(x => x.Key == "item_tier");
        (itemTier.Key != null).Should().Be(shouldKeep);
    }

    [Test]
    public void ValueAssignedtoRecombobulator()
    {
        var price = Random.Shared.Next(1_000_000, 10_000_000);
        var auction = new SaveAuction()
        {
            FlatenedNBT = new() { { "rarity_upgrades", "1" } },
            Tag = "KEVIN"
        };
        SetBazaarPrice("RECOMBOBULATOR_3000", price);
        var key = service.ValueKeyForTest(auction);
        Assert.That(key.ValueBreakdown.First().Value, Is.EqualTo(price));
    }

    private void SetBazaarPrice(string tag, int value, int buyValue = 0)
    {
        var sellOrder = new List<dev.SellOrder>();
        if (value > 0)
            sellOrder.Add(new dev.SellOrder() { PricePerUnit = value });
        service.UpdateBazaar(new()
        {
            Products = new(){
                new (){
                    ProductId =  tag,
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
    //[Test]
    public void HyperionMostSimilar()
    {
        var baseAuction = new SaveAuction()
        {
            Enchantments = new() {
                    new(EnchantmentType.impaling, 3),
                    new(EnchantmentType.luck, 6),
                    new(EnchantmentType.critical, 6),
                    new(EnchantmentType.cleave, 5),
                    new(EnchantmentType.looting, 4),
                    new(EnchantmentType.smite, 7),
                    new(EnchantmentType.ender_slayer, 6),
                    new(EnchantmentType.scavenger, 4),
                    new(EnchantmentType.experience, 4),
                    new(EnchantmentType.vampirism, 6),
                    new(EnchantmentType.fire_aspect, 2),
                    new(EnchantmentType.life_steal, 4),
                    new(EnchantmentType.giant_killer, 6),
                    new(EnchantmentType.first_strike, 4),
                    new(EnchantmentType.thunderlord, 6),
                    new(EnchantmentType.ultimate_wise, 5),
                    new(EnchantmentType.cubism, 5),
                    new(EnchantmentType.champion, 4),
                    new(EnchantmentType.lethality, 6),
                    new(EnchantmentType.prosecute, 5),
                },
            FlatenedNBT = new() { { "rarity_upgrades", "1" },
                { "hpc", "15" },
                { "champion_combat_xp", "437497.3933520025" },
                { "upgrade_level", "5" },
                {"ability_scroll", "IMPLOSION_SCROLL SHADOW_WARP_SCROLL WITHER_SHIELD_SCROLL" } },
            Tier = Tier.MYTHIC,
            Reforge = ItemReferences.Reforge.withered,
            Tag = "HYPERION"
        };
        var comparedTo = SniperServiceTests.Dupplicate(baseAuction);
        comparedTo.Enchantments = new List<Core.Enchantment>() { new(EnchantmentType.ultimate_legion, 5) };
        comparedTo.HighestBidAmount = 1_000_000;
        service.AddSoldItem(SniperServiceTests.Dupplicate(comparedTo));
        service.AddSoldItem(SniperServiceTests.Dupplicate(comparedTo));
        service.AddSoldItem(SniperServiceTests.Dupplicate(comparedTo));
        service.AddSoldItem(SniperServiceTests.Dupplicate(comparedTo));
        service.FinishedUpdate();
        LowPricedAuction flip = null;
        service.FoundSnipe += (f) =>
        {
            flip = f;
        };
        var toExpensive = SniperServiceTests.Dupplicate(baseAuction);
        toExpensive.StartingBid = 890_000;
        service.TestNewAuction(toExpensive);
        // Non exact matches have to have higher profit
        Assert.That(flip, Is.Null);
        service.TestNewAuction(baseAuction);
        // uses median of the different most similar sells
        Assert.That(1_000_000, Is.EqualTo(flip.TargetPrice));
    }
}