# AI_USAGE.md

## Which tool

**Claude Code** (Anthropic's coding agent, used inside VS Code), running **Claude Sonnet 5.5** in the
sessions behind the later steps. It read and edited the repository, ran the tests, ran Docker and
`curl`, and wrote code, tests, load-test scripts and these documents. No other AI tool is used.
**The service itself contains no AI**: nothing in `app/` calls a model.

## How I worked with it

The rules are in [CLAUDE.md](CLAUDE.md), which is my brief to the agent and is checked in:

- **Plan first, in plain English, and wait for my approval** before any code. Anything touching more than about four files had to be split.
- **Small steps, one commit each.** The agent never committed.
- **Tests first for the risky parts** (concurrency, webhook processing, recovery), written red before the code.
- **No new dependency without asking.** Only the libraries listed in `requirements*.txt` were approved.
- **Explain every non-obvious line**, and say what happens if two requests run a function at the same moment, because I had to be able to defend every line in a live review. I asked it to explain parts I did not fully follow (for example why the webhook route is `async` while the rest are plain `def`, and what each function in `payments.py` is for).
- **Comments in my style.** I rewrote the comments of the first steps in short, numbered, plain language and had the agent match that style for the rest.

## What the agent did

- Wrote the models, migrations, services (holds, history, payments), routers, the sweeper and inbox workers, and the startup order.
- Wrote the tests (315), including the concurrency races, the decision-table cases and the crash-recovery tests that `SIGKILL` a subprocess.
- Wrote the load-test generator and ran it, including the three container kills, and ran the live `docker kill` check.
- Wrote this README, FAILURES.md and `loadtest/README.md`, from the measured results.

## What I decided and did

- The requirements, the three rules, the stack and the layering (CLAUDE.md).
- Database Models and Constrictions
- The design choices behind the decision table, for example **never cancel another buyer's live hold** (a late payment whose unit is taken becomes `refund_required`).
- Approval of every plan, review of every step, and every commit.
- The scope: no authentication, no frontend, no extras beyond the brief.

## How I checked what the agent produced

I did not accept "the tests pass" on its own, because an AI can write tests that pass for the wrong reason.

- **Real Postgres only**, never SQLite.
- **Mutation checks:** for the risky code, the agent deliberately broke it (removed the unit lock, committed early inside `process_event`, dropped `skip_locked`, started the workers before the drain) and showed that tests turned red. Concurrency tests were run in loops (20 to 50 times) to look for flakiness.
- **Real crashes, not mocks:** `SIGKILL` of a subprocess at chosen points, and `docker kill` of the container under load.
- **The load test checks the database against the three rules**, and I had the agent prove those checks can fail by tampering with the data.

## Where the AI was wrong (caught, then fixed)

- **Tests that passed for the wrong reason.** Atomicity tests used `pytest.raises(RuntimeError)`, but `NotImplementedError` is a subclass of it, so they passed without testing anything. They now match the exact message.
- **A one-sided race test.** One side won every round, so the race was never really exercised. It was changed to alternate delays and now splits roughly evenly.
- **A load-test check that was wrong, not the system.** It reported "1,336 buyers hold 500 units" as a double sale, but the holds had expired and units were legitimately taken again one after another. The database showed zero overlapping holds, and the check was rewritten.
- **A crash-test run that did not test what it claimed.** The first run with kills ended before kills two and three, because buyers gave up when cut off. It was discarded and the buyers were changed to retry safely.
- **A misattributed warning:** the agent once tied a pytest warning to a mutation run; it is a third-party deprecation notice.

## What I cannot claim

Passing tests and one clean run on one laptop show that the failure cases I thought of did not occur.
They do not prove the absence of other bugs. [FAILURES.md](FAILURES.md) lists the known weak points,
the biggest being throughput under the 5,000-buyer stampede.
