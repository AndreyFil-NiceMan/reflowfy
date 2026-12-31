# Routes: which kind of work is this?

Before anything else, sort the request into one kind and say it to the user in one line ("I take
this as a bug: first a test that fails"). They can correct it. The kind says what must happen
before the work starts; the lane (`docs/feature-workflow.md`) still follows from the changed files.

| Kind | The request | First |
|---|---|---|
| Question | asks how, why, whether or in what order; wants an answer or something shown | the answer, from the code; no change |
| Look and report | wants something searched, audited, researched or thought through: "look for bugs", "how can we improve X" | the report, ranked; the user picks, and each pick is sorted again |
| Bug | something gives a wrong result, an error, or does not do what it says | a test that fails, and the cause in one sentence |
| Console change | what the console already has should look, read or be arranged differently | a picture before and after |
| New feature | a user could do, write or see something they cannot today, in the console too | a plan the user approves (`planning.md`) |
| Speed or cost | something works and should be faster, smaller or cheaper, CI included | a measurement, and the number to reach |
| Upkeep | code, tests, rules, gates, agents: nothing a user of Reflowfy sees | the steps, a line each; gate files only with the user's yes |
| Release | a version, its notes, or merging what is open | green checks on `main` |

- **What decides is what the user would have afterwards,** not the words. "I have a problem: I
  must type a path" asks for a new feature; "why do I need to run this every time?" is a question.
- **Asked for as a plan:** a plan for one named thing is a new feature. "How can we improve" an
  area, with no thing named, is look and report.
- **A small addition to something that is there** (a name beside a path, a filter on a list) is a new
  feature too, but needs no plan file, readers or approval: say in a few lines, or a picture, what
  the user will write or see, and start.
- **An error on the user's own setup** is a bug until the cause is found, even if it ends as advice.
- **A request with several kinds** is cut up, each part sorted by itself.
- **Unsure between two?** Take the one that comes first here: new feature, bug, console change,
  speed or cost, upkeep, look and report, question. Never take a new feature for something smaller.

**How well it sorts** (2026-12-31): a fresh agent that had only this page and the user's own words
sorted the last 30 requests of the project, 28 as the work turned out to be (judged by the author of this page), and 27 of the 30 before
them. No new feature was taken for something smaller. The mistakes: a bug worded as "I don't like"
(two panels that moved together) became a console change; the other four took the stricter kind.
