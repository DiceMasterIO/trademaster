"""Writes script.md (lines with pictures) and text/NN-*.txt (what the voice reads)."""
import pathlib, re

CHAPTERS = [
("01-opening", "Opening", [
 ("Every online game has a moment like this one. Two players, one sword, and a deal.", "Night sea. One sword turns slowly in the light. Two lamps drift towards it."),
 ("It looks simple. Take the sword from her, give it to him, move the gold the other way.", "The swap, drawn as three plain arrows."),
 ("But thousands of people are doing it at once. Servers crash. Connections drop. And some players are trying to cheat.", "Camera pulls back: the whole sea lights up with trades. One town flickers and goes dark."),
 ("This is TradeMaster. It is the trading and economy backend for online games. You add it to your game server, and it takes care of who owns what.", "Title. The vault and its balance rise in the middle of the sea."),
 ("First, let's see what it does. Then we'll try to break it.", "The balance settles. Dive towards the first town."),
]),
("02-the-map", "How to read this", [
 ("Before we start, here is what you are looking at.", "Slow orbit over the sea."),
 ("Each island town is a game server. Each lamp is a simulated player.", "One town lights up, then its lamps."),
 ("And each light that crosses the water is a real call to TradeMaster, from a real run. None of it is faked.", "Follow a single light from a lamp to the vault and back."),
 ("The vault in the middle is Postgres, an ordinary database. That is where the truth lives.", "Vault glows, everything else dims."),
 ("Keep an eye on the bar at the bottom. It counts every coin and every sword straight from the database, all the way through. Two numbers matter most: gold missing, and swords duplicated.", "The bar lights up. 'Gold missing' and 'Swords duplicated' are ringed."),
]),
("03-loot-and-crafting", "Loot and crafting", [
 ("Meet Mira. She is a blacksmith.", "Mira's portrait and colour, held."),
 ("She clears a wolf den, and iron ore drops into her backpack. In the game, that is loot. For the studio, it is one call.", "Backpack fills. Beside it, the mint call."),
 ("Stacks can be split, and put back together.", "One stack becomes two, then one again."),
 ("Then she goes to the forge. Ore goes in, a small fee is paid, her hammer is needed but not used up, and a sword comes out.", "Craft window. Each part lights up as it is named."),
 ("All of that happens together, or not at all. There is no moment where the ore is gone and the sword is missing.", "The four parts close into one block."),
 ("She calls it Greywake. Remember this sword. We are going to follow it for the rest of the film.", "Greywake alone, its name set large."),
]),
("04-the-trade", "A trade between players", [
 ("Tobin is a traveller, and he wants that sword.", "Tobin's portrait and colour, held."),
 ("They open a trade. Mira puts in Greywake. Tobin offers four hundred gold. Mira is happy, and confirms.", "Trade window. Green tick on Mira's side."),
 ("Now watch the oldest trick in the book. Just before the end, Tobin lowers his offer to forty.", "400 becomes 40, in red."),
 ("Mira's confirmation is gone at once. Every change to a deal clears both confirmations.", "The tick shatters. 'Confirmation reset'."),
 ("Tobin tries to push the old deal through anyway. TradeMaster says no, and tells the game exactly why.", "Code panel: the commit call, then the real error."),
 ("So he puts the four hundred back. Both say yes, and sword and gold change hands in the same instant.", "Sword and gold cross. Both wallets update together."),
]),
("05-the-auction", "The auction house", [
 ("Tobin doesn't keep it for long. He takes it to the auction house.", "Greywake travels to the auction hall."),
 ("While it is listed, nobody can trade it away behind the buyer's back. It is locked.", "A small lock closes on the sword."),
 ("Isolde, a knight, searches for a longsword, finds it, and bids four hundred and twenty.", "Isolde's portrait. Search results, then her bid. Her gold moves aside as 'held'."),
 ("Mira wants her sword back, and bids four fifty. Isolde gets her gold back in the same step as the new bid. She never has to ask for it.", "Mira's bid. 420 flows back to Isolde."),
 ("Seconds before the end, Isolde bids five hundred. The auction gets a little longer, so nobody wins just by having the fastest finger.", "Timer turns red, then stretches."),
 ("Sold. Tobin gets his money, the tax leaves the game, and his deposit comes back.", "The bill, line by line."),
 ("And if you don't like waiting, there is a buy it now price as well.", "A second listing is bought at once."),
]),
("06-wallets-and-items", "Wallets and items", [
 ("Players hold different kinds of money. Gold they earned, money they paid for, and rewards from an event that will soon run out.", "Isolde's purse, three rows."),
 ("When Isolde pays for something, the money that expires soonest is spent first.", "The expiring coins go first, then the others."),
 ("Some items belong to whoever wears them. Once she puts on this ring, it cannot be sold.", "Ring on. A sale is refused, with the reason."),
 ("Items can carry anything your game needs, like an engraving, or be locked while they are being repaired.", "'For the long road' appears on the blade. A lock opens and closes."),
]),
("07-behind-the-counter", "For the people who run the game", [
 ("Now let's step behind the counter, to the people who run the game.", "Camera passes through the vault wall."),
 ("Every item remembers its whole life. Here is Greywake: forged by Mira, sold to Tobin, won by Isolde.", "The sword's history as a line of lights."),
 ("If a balance bug shows up at three in the morning, you can freeze one kind of item, or pause all trading, while everything else keeps running.", "One item type goes grey. Then the trade routes pause, and resume."),
 ("If a payment is reversed by the bank, the gems it paid for are taken back.", "A store receipt is torn, the money leaves the wallet."),
 ("If a player asks to be forgotten, their name is removed, and the books still add up.", "A name fades from every record. The balance does not move."),
 ("And everything that happens is also an event your other systems can read, for quests, mail, or statistics.", "Lights leave the vault towards small new buildings."),
 ("You can do all of this from Rust, from Node, or from Python.", "The same call, three times."),
]),
("08-two-buyers", "One sword, two buyers", [
 ("So that is a good day. This is a bad one.", "The sea darkens. Isolde's lamp turns red."),
 ("A thief gets into Isolde's account. She has Greywake, and two friends, Crow and Jackdaw.", "Thief's silhouette. Crow left, Jackdaw right, sword between."),
 ("From two different servers, at the same moment, she gives the same sword to both of them.", "Two lights leave two towns together."),
 ("First, the way most of us have written it once. Look whether she has the sword. She does. Then hand it over.", "Naive code. Each line lights up as it is spoken."),
 ("But both servers looked before either of them wrote. So both said yes, and now there are two swords.", "Slow motion replay, the two timelines side by side. The sword splits in two."),
 ("We ran that two thousand times. Almost every sword became two.", "The field of swords fills with red pairs."),
 ("That code passes every test you do with one player. It fails on launch day.", "Hold on the red field."),
 ("Now the same attack on TradeMaster.", "Field clears. Same sword, same friends."),
 ("The first request locks the sword. The second has to wait, looks again, and finds that it is no longer hers to give.", "Replay: one line runs, the other waits, then stops."),
 ("Two thousand swords. Four thousand attempts. Each sword was delivered exactly once.", "The field fills with gold, one mark each. Duplicated: 0."),
]),
("09-lost-reply", "The reply got lost", [
 ("Here is a question that keeps server programmers awake. You send a payment, and the reply never comes. Did it go through?", "A light goes out to the vault. The returning light goes out halfway."),
 ("If you don't send it again, the player may lose their purchase. If you do, they may pay twice.", "Two paths, both ending badly."),
 ("With TradeMaster, every request carries its own key. So just send it again.", "The key is highlighted in the call."),
 ("We send this one five times. It is paid once, and every time you get the same answer.", "Five lights in, one payment, five equal answers."),
 ("And if somebody uses that key for a different payment, it is refused.", "A sixth light with another amount bounces off."),
]),
("10-server-dies", "A game server dies", [
 ("Now let's break something bigger. This town is a game server, full of players in the middle of trades.", "Approach one busy town."),
 ("And we kill it. No warning, no shutdown.", "The town goes black at the word 'kill'."),
 ("Its players move to the other servers, and the same requests are sent again.", "Lamps cross the dark water to other towns."),
 ("Each of those trades either happened completely, or not at all. When it is sent again, it counts once.", "The open trades, one by one, turn gold."),
 ("Nothing was half finished. The counters have not moved.", "The bar: missing 0, duplicated 0."),
]),
("11-database-dies", "The database dies", [
 ("That was one server. But what about the vault itself?", "The camera turns to the vault. Silence."),
 ("We kill the database, while everybody is trading.", "Vault goes dark. All lights stop at the shore."),
 ("Until it is back, nobody can trade. The game servers don't fall over. They wait, and they try again.", "Lights gather and wait at the shore. A clock runs."),
 ("Then Postgres comes back, and reads its own journal.", "The vault lights up from the bottom, line by line."),
 ("Every single trade that was ever confirmed to a player is still there.", "Confirmed trades counted against the vault. Lost: 0."),
]),
("12-update", "An update while people play", [
 ("Not every shutdown is an accident. Sometimes you just want to ship an update.", "Calm sea, morning light."),
 ("So we replace every game server, one after another, while people keep trading. No maintenance window.", "Towns go out and return one at a time, the lights never stop."),
]),
("13-gold-sellers", "Gold sellers", [
 ("Now for a quieter kind of trouble: people selling gold for real money.", "A back alley of the auction hall."),
 ("A common trick is to buy something worthless for a fortune. Here, one of them pays more than twenty times the going price, right past the cheaper offers.", "Cheap offers in a row. One absurd price is bought."),
 ("TradeMaster notices, and holds the money back for a day, so a person can take a look.", "The coins stop halfway, in a glass case."),
 ("It also sees gold going round in circles, from one account to the next, and back to the first.", "A loop of lights closes."),
 ("Nobody gets banned by a machine, unless you ask for that. Your team gets the evidence, and decides.", "The flag opens as a page of evidence."),
]),
("14-stolen-sword", "The stolen sword", [
 ("Which brings us back to Greywake.", "Greywake, held by the thief's friend."),
 ("The friend sells it to Tobin. Tobin has no idea, and sells it on to Mira.", "The sword passes twice, gold flows back."),
 ("A game master wants to undo the theft. But if you only undo the first step, Mira loses her gold for a sword she bought honestly. So that is refused.", "First undo bounces off, with the reason."),
 ("Instead, it is undone from the newest step to the oldest.", "The chain folds back, link by link."),
 ("Mira has her gold back. Tobin has his. And Greywake is home with Isolde.", "Each portrait lights up at its name. The red leaves Isolde's lamp."),
]),
("15-scale", "From one server to many", [
 ("What happens when your game grows?", "One single town in a wide, dark sea."),
 ("You add game servers. They keep nothing important to themselves, so you can start as many as you need.", "Town after town lights up. Measured rate climbs."),
 ("They all share one database, and that is the honest limit. We show you what we measured, on the machine we measured it on.", "The measured curve, with the machine's name. It flattens where it flattens."),
 ("And when one is not enough, each world of your game can have its own.", "A second sea with its own vault appears on the horizon."),
]),
("16-is-it-real", "Is the counter real?", [
 ("You have been looking at two zeros for a while now. You should not trust them just because we say so.", "Zoom to the two zeros."),
 ("So let's cheat. First we try to rewrite the history of the ledger. The database refuses.", "The edit bounces off."),
 ("Then we go around TradeMaster, straight into the database, and give someone a million gold.", "A hand reaches into the vault."),
 ("There. The counter jumps, and the audit points at the exact wallet.", "The balance tips. 'Gold missing' jumps. The wallet is ringed in red."),
 ("We take it back out, and it returns to zero.", "The balance settles."),
]),
("17-the-audit", "The books", [
 ("Now we stop the world.", "Every light freezes in the air."),
 ("Every game server kept notes of what each player was told. We compare all of them with the database, coin by coin, sword by sword.", "Lamps send their notes in. Lines are ticked off."),
 ("Nothing is missing. Nothing exists twice.", "Two zeros, large. Hold."),
]),
("18-closing", "Try it", [
 ("TradeMaster is open source, and free to use. It runs on the Postgres you probably have already.", "The sea at dawn."),
 ("It is young. It has not run in a live game yet, and we won't pretend that it has.", "Quiet. One town, one lamp."),
 ("So don't take our word for it. This whole demo is one command. Run it on your own machine, and try to break it yourself.", "The command, set large. Then the repo address."),
 ("And if you do break it, we would really like to know how.", "Greywake turns once more. Fade."),
]),
]
here = pathlib.Path(__file__).parent
words = 0
md = ["# TradeMaster demo film: voiceover script", "",
      "One audio file per chapter, named like the heading (for example `08-two-buyers.mp3`). Lines are",
      "separated by pauses, so each can be matched to its picture.", ""]
for old in (here / "text").glob("*.txt"): old.unlink()
for name, title, lines in CHAPTERS:
    n = sum(len(l.split()) for l, _ in lines); words += n
    md += [f"## {name}: {title}", "", "| Line | Voice | Picture |", "|---|---|---|"]
    for i, (line, picture) in enumerate(lines, 1):
        assert "|" not in line + picture and "\u2014" not in line
        md.append(f"| {name[:2]}-{i:02} | {line} | {picture} |")
    md.append("")
    (here / "text" / f"{name}.txt").write_text(' <break time="1.2s" />\n\n'.join(l for l, _ in lines) + "\n")
mins = (words / 150) + sum(len(c[2]) for c in CHAPTERS) * 1.2 / 60
md.insert(5, f"{len(CHAPTERS)} chapters, {sum(len(c[2]) for c in CHAPTERS)} lines, {words} words, about {mins:.0f} minutes with pauses.\n")
(here / "script.md").write_text("\n".join(md))
print(len(CHAPTERS), sum(len(c[2]) for c in CHAPTERS), words, round(mins, 1))

# The two files the voiceover is recorded from: part1 has chapters 01-08, part2 has 09-18.
texts = [p.read_text().strip() for p in sorted((here / "text").glob("*.txt"))]
for part, chapters in (("part1", texts[:8]), ("part2", texts[8:])):
    (here / f"{part}.txt").write_text(' <break time="2.5s" />\n\n'.join(chapters) + "\n")
