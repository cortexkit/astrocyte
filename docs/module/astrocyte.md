# Spending Tracker

Spending Tracker records what every AI call on your computers used and what it cost, and it stops paid work at the limits you set. It covers calls paid per use through an API key and calls that a subscription covers. The module id is `astrocyte`.

## What it does

- **Records every call once.** Calls that CortexKit makes itself, media calls (images, voice, transcription), web searches and embeddings are recorded with their model, tokens or units, sign-in, time and the Fonso and project they were for. A Fonso is a long-lived AI partner you work with.
- **Reads the AI apps you already use.** It reads the session files of Claude Code, Codex, OpenCode, Pi, Oh My Pi, Gemini CLI, Goose, Kimi CLI and Kimi Code, so Analytics shows your use before CortexKit, too, as far as the app still has it: Claude Code and Gemini CLI delete session files after 30 days, unless you set another time there. The files are only read, never changed.
- **Prices each call.** Prices come from the Model Catalog with the date on which they applied, including higher prices for very long chats, faster modes and time of day. A call without a published price stays marked as such; it is never counted as free.
- **Tells paid from covered.** A call that CortexKit makes through a pay-per-use key counts as money spent. A call that your subscription covers costs nothing extra, and its value at the provider's list price is shown beside it.
- **Shows what a subscription is worth.** It compares the quota a plan used with the list price of the same calls. AI Model Routing uses that figure to decide between a subscription and a paid key.
- **Keeps your limits.** Before paid work starts, the module that wants to spend asks the Spending Tracker. At a limit it refuses, or asks you with a card, as you choose.
- **Adds up spending across computers.** Paired computers share their totals for Analytics and spending limits.
- **Shows whether prompt caches work.** For each step of a chat it records how much of the prompt came from the provider's cache, and, for chats that CortexKit runs, why a cache was lost.

It works with these modules, and it goes on recording when one of them is missing:

- **Model Catalog** serves the prices. Without it, calls are recorded and priced later.
- **Credential Vault** says which sign-ins are pay-per-use, which plans you have and which keys have a monthly free amount. The Spending Tracker sees this description only, never a key.
- **Usage Limits** reports how much quota each subscription has left.
- **Connected Devices** and the **Message Bus** carry the totals between your computers.
- **Approvals** shows the card when a request would go over a limit and you chose to be asked.

## How to use it

It needs no setup. The first start reads the history of your AI apps, which takes minutes when there is a lot of it. New calls are recorded meanwhile.

- **See what you spent:** open **Analytics** in the Alfonso desktop app. Reports group CortexKit spending by day, model, provider, Fonso, project and subscription. The separate Unmanaged report shows calls from apps you started outside CortexKit. **Runs** lists single jobs with their cost and can show unmanaged calls in a separate group.
- **Set a limit:** in Analytics, open **Budgets**. You can limit all paid usage of CortexKit, each Fonso, one Fonso, a project or a sign-in, per day or per month, in US dollars. Choose whether the limit is for all computers or for this one.
- **Decide about media:** a Fonso asks you before it makes an image, a video, speech, music or a transcription. You can give it an allowance instead, per day, per month or once.
- **Use a provider's monthly free amount:** some keys include free usage, such as 1,000 searches a month. Set the amount on the sign-in in the Credential Vault; only what goes beyond it counts as spent.
- **Check a sign-in:** if a key is shown as covered by a plan although you pay per use, or the other way round, change it on that sign-in in the Credential Vault. The change applies to new calls.

## Features

Everything works the same on macOS, Linux and Windows.

| App | What is read |
| --- | --- |
| Claude Code, Codex, Pi, Oh My Pi, Gemini CLI, Kimi CLI, Kimi Code | every model call in its session files |
| OpenCode 1 and 2 | every finished message in its database |
| Goose | every model request in its database; for chats from before Goose 1.45, the total of each chat |

Copies of a call in forked, resumed or moved sessions count once.

### Restoring the spending ledger

When Backup and Restore copies back the ledger, Spending Tracker keeps the recorded spending and limits history. It reads new session data from the current computer's configured sources, not from paths recorded in the backup.

The Tracker sets aside pending spending cards and does not carry over an unused approval or resume work from the backup. It keeps existing reservations and matching records so that charges reported late can still be counted. This applies even when restoring to the same computer. An ordinary restart on the same computer does not set aside cards merely because the Tracker restarted.

## Security

**What it reads.** The session files of the AI apps above, on this computer. It takes model names, token counts, times, session ids and folder names from them. It doesn't store your messages or the replies.

**What it stores.** Everything lies in its data folder, `cortexkit/astrocyte` in your data home, and other accounts on the computer can't read it. The ledger, `store.db`, is append-only: a correction adds an entry and never changes an old one. What the desktop app's Cache panel shows live is kept for one day, and the evidence for lost caches for 30 days. Backup and Restore backs up the ledger.

**What it sends.** It sends nothing to the providers or to any website. Your paired computers get what you spent today and this month, in total and for each project, Fonso and sign-in, so that a limit set there counts it. When you open Analytics for all computers, they get summed figures, too. They travel through the Message Bus and Connected Devices.

**Who can ask it.** The Alfonso apps on this computer and your paired devices can read your spending. Other modules can read what they need for their work and ask whether they may spend. An automation can only read.

**What needs approval.** Raising or removing a limit asks you to verify it's you. A request over a limit asks you with a card, if you chose that; otherwise it is refused. If the program that runs the work supports it, one yes can cover the whole run up to the extra amount on the card. It ends with the run or the period, or when you change the limit. When a program on this computer wants to add to or correct your recorded spending, you verify that it's you first, and the question says what will change. On a computer that has no way to ask you, such a change is refused.

**Known limits.**

- A limit uses published prices. It can subtract a monthly free amount you set. It does not know your discounts or taxes. **Paid extras on a subscription can appear as covered by the plan.** For example, a provider can draw on purchased credit after your quota runs out without telling the Tracker which calls cost extra.
- **Limits cover what CortexKit and its Fonsos spend.** Claude Code, Codex and other apps that you start yourself don't ask before they spend, and their session files don't say which key or subscription paid. The Unmanaged report shows list prices and any recorded corrections, without using monthly free amounts or splitting subscription fees across those calls. New limit totals exclude them. An older computer's last known limit totals can still include a correction until it updates and shares fresh totals; switching it off does not turn its spend into zero.
- When paired computers run different versions, a computer that cannot distinguish CortexKit from unmanaged usage may be unavailable in the combined report. Its unsplit free-amount usage does not enter the report or Runs calculation.
- When the Tracker measures a subscription's worth, calls that name no payer can make an hour unusable. If too few hours are left, no figure is shown. A corrected outside call that names a payer does not remove its hour. It adds no value to the measurement, but the provider's quota reading may still include it, so the multiplier can read low. An older peer can still include such a correction in the figures it shares, and the receiving computer cannot tell.
- If you switch off Connected Devices, the Tracker measures subscription value from this computer alone. If you also use the plan on another computer, the figure can be too low.
- Two computers can each let a request through in the seconds before their totals reach each other.
- If you moved an app's folder with a variable such as `CLAUDE_CONFIG_DIR` or `CODEX_HOME`, the Spending Tracker finds it only if the CortexKit service knows the variable, too. A line in `.zshrc` or `.bashrc` doesn't reach the service.
- An app that runs inside WSL writes its session files there. Install CortexKit in WSL to see its calls.
- While the Spending Tracker isn't running, for example in the seconds of an update, paid requests go out without a check. They are recorded afterwards and count toward the limit then. Only media that a Fonso makes is refused in that time.
- When a paid call has no published price, its estimate can still count against a limit. If neither a price nor an estimate is available, the Tracker cannot add an amount. The total shown can be too low.

## Settings

Change them on the Budgets page and under **Settings → Spending Tracker** in the desktop app. A change applies at once. The settings file is `cortexkit/astrocyte.jsonc` in your config folder; you don't need one to start.

```json
{
  "harness_ingest": { "enabled": true, "exclude": [] },
  "spend_limits": {
    "overall": { "month_usd": 200 },
    "alfonso_default": { "day_usd": 20 },
    "at_limit": "refuse",
    "when_unreachable": "keep_going"
  }
}
```

### `/harness_ingest`

**Local app usage.** `enabled` (default: `true`) turns reading the AI apps on or off, and `exclude` names single sources to skip, such as `goose`. What was recorded stays. CortexKit's own calls are read in any case, because your limits need them. Only a source that you name in `exclude` is left out completely, and then its calls don't count toward limits either.

### `/spend_limits`

**Spend limits.** No limit is set until you set one. Amounts are US dollars from 0 to 1,000,000, as `day_usd` and `month_usd`.

| Setting | What it limits |
| --- | --- |
| `overall` | all paid usage of CortexKit together |
| `alfonso_default` | each Fonso, unless it has its own limit |
| `alfonso` | single Fonsos, by id |
| `project` | single projects, by id |
| `sign_in` | single sign-ins, by their id in the Credential Vault |
| `media` | media a Fonso makes: ask each time (the default), or an allowance |

A limit of 0 stops all paid usage in its scope. When several limits apply, each of them has to have room.

### `/spend_limits/at_limit`

**At a spend limit.** `refuse` (default) stops the request. `card` asks you, and the request waits for your answer.

### `/spend_limits/when_unreachable`

**When this computer can't reach the others.** `keep_going` (default) checks against the last totals it knows. With `stop`, this computer refuses paid requests under a spending limit if it cannot read the shared totals or has not exchanged totals in the last minute. Another computer being switched off does not by itself stop work here. A media allowance on its own still uses the last known totals.

### `/spend_limits/time_zone`

**Spend limit time zone.** The time zone whose midnight starts a new day and month, such as `Europe/Madrid`. Each computer uses its own time zone by default. Daily limits combine totals only for days that started at the same moment. Monthly limits do the same for months. Choose one time zone for all computers to make both limits reset together.

## Commands

Spending Tracker has no `ck` commands of its own. `ck health astrocyte` shows its state, `ck module logs astrocyte` its log, and `ck config` its settings.

## Troubleshooting

`ck doctor` checks that its store can be opened by this version, isn't damaged and can be read only by you. For each problem it says what to do.

- **Analytics is empty after the first start:** the history of your AI apps is still being read. With a very long history that takes several minutes, and the figures grow meanwhile.
- **An app's calls are missing:** check that it isn't skipped under **Settings → Spending Tracker**, and that its session files are in their usual folder. If a variable moved them, set it for the CortexKit service: on macOS with `launchctl setenv`, on Linux in a file in `~/.config/environment.d/`, on Windows as a variable of your user account. Then restart the service.
- **Health says that new records of an app could not be read:** the app or module changed the way it writes its records, and this version doesn't know the new form yet. Spending is missing until it does. Update CortexKit; the message ends by itself.
- **A call has no price:** the Model Catalog has none for that model or that kind of usage. Once it has one, new calls are priced; the count on the Budgets page covers this month.
- **A subscription shows as pay-per-use:** the Credential Vault doesn't know the plan of that sign-in. Set it there.
- **Paid work was refused although money is left:** the next request may cost more than the remaining amount. Other requests may have reserved part of your budget. Check the limit named in the message: it may be for a project or a sign-in rather than for all spending.
- **The totals of another computer are missing:** if it is offline, its last totals still count for the same day or month. If you changed the shared time zone while it was off, the limit can leave out its spending until it reconnects and reports totals for the new time zone.
- **After `ck upgrade --undo` some calls are missing:** the calls since the update are read again from your apps' histories. Those of chats that were deleted in between can't be, nor can media, web searches and embeddings. CortexKit itself deletes the files of its finished jobs after about an hour. **Limits don't count what is missing,** so more can be spent this day and month than you set. Lower a limit by that amount if it matters.
