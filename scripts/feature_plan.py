"""The plan of a new feature: what it holds, and who reads it before the user does.

    python3 scripts/feature_plan.py new docs/plans/<feature>.md               # an empty plan
    python3 scripts/feature_plan.py prompt <user|expert|skeptic> <plan> [n]   # for round n
    python3 scripts/feature_plan.py check <plan>                              # what is missing

How it is used: docs/factory/planning.md. `feature_gate.py` refuses a coverage map whose plan is
incomplete or not approved. Standard library only.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PLANS = "docs/plans/"
MAX_ROUNDS = 2

SECTIONS = {
    "The request": "What the user asked for, in their own words, and what they said about it since.",
    "The user story": "As a <who>, I want <what>, so that <why>. What do they do today instead?",
    "What the user writes and sees": "The whole pipeline file, a command with its output, or the "
    "console page. Every option: its name, type, default. The message for each likely mistake.",
    "How it fits what is there": "",
    "What is left out": "What someone may expect and will not get, and why.",
    "What changes for existing users": "Behaviour, settings, the database, an upgrade under way.",
    "How we know it is done": "One promise a line. Each becomes a [[cover]] entry with its test.",
    "The steps": "1. What the first pull request adds, and which promises it keeps. One numbered "
    "line per pull request, in the order they merge, each about 400 changed lines at most without "
    "tests and docs, and each leaving main fit to release.",
    "Questions for the user": "2 to 4 choices, what each costs, the one recommended. Or: none.",
    "What the readers found": "",
}

# What Reflowfy has, as docs/reference/README.md lists it: a plan answers for each.
FEATURES = (
    "Sources and cutting into jobs",
    "Transformations",
    "Destinations and fan-out",
    "Retries",
    "Rate limits and parking",
    "Duplicate protection",
    "Stopping and retrying a run",
    "DLQ",
    "Schedules",
    "Pipelines that start pipelines",
    "Secrets",
    "`reflowfy test` and the testing toolkit",
    "Local and distributed mode",
    "HTTP API",
    "Web console",
    "Logs, metrics and history",
    "Deploy and upgrade",
    "The docs site",
)
ANSWERS = ("works", "does not work", "not affected")

READERS = {
    "user": """You write pipelines with Reflowfy at work. You know Python, not how Reflowfy is made. Read the
plan and what a user can know (docs/reference/README.md, and the files of it you need), and none
of the framework's code.
1. Write in a temporary folder the pipeline of the user story, and two more a real team would
   want, from the plan alone. Where did you have to guess a name, a type, a default or an order?
2. Is the story true? Who has this need, and does the result meet it, or only a part of it?
3. Make the mistakes a new user makes: does the plan say what they are told?
4. Does it look like the rest of Reflowfy: the same names for the same things?""",
    "expert": """You know Reflowfy's code. Hold each claim of the plan against it.
1. Take the table row by row. Open the code of that feature and follow what happens to this one:
   "works" and "not affected" are claims to disprove. Read the rules file of the area
   (.claude/rules/). Quote file:line for every row you say is wrong.
2. Two features at once: a retry of a job that was half done, a parked slice, a fan-out where one
   destination fails, a redelivered message, a run that is stopped, a worker of the older version.
3. Does each promise have a test that could fail, at the cheapest level that shows it?
4. Which code would it change, and does something there already do a part of it?
5. docs/factory/known-mistakes.md lists the kinds of bug this project keeps having: which of
   them does the plan walk into?
Where it is cheap, try it: a small script in a temporary folder, never in the repository.""",
    "skeptic": """You think this feature should not be built like this. Make the best honest case.
1. Can a user do it today, with what docs/reference/ lists or a few lines of their own? Write it.
2. What is the smallest version that still meets the story? Name each option nobody would miss.
3. What will hurt in a year: a default that cannot be changed later, a new dependency, a way to
   lose or repeat records, a cost for people who do not use it, an install without internet?
4. What do similar tools do here, and why? Say when you did not look it up.
5. "The steps": which one is too big to read in one sitting, or could be two? After which one
   could main not be released, or would a user meet half a feature?
6. Does it go against docs/factory/rulings.md, or decide something that is the user's to decide?""",
}

PROMPT = """You read the plan of a feature of Reflowfy before anything is built. You did not write it.
The plan: {plan}. "The request" in it holds the user's own words: a plan that answers something
else, or leaves a part of it out without saying so, is a blocker.

{reader}

Write each finding as
  [blocker] <section or table row>: what is wrong. What happens if it is built so: <who meets what>
  [note] ... for anything smaller
A blocker is a plan that would give its user the wrong thing, lose or repeat records, break what
people have, or that cannot be built as written. Say what to change, not only what is wrong. Do
not change the plan. End with a line `verdict: pass`, or `verdict: fail` when there is a blocker.
"""

LATER = """
This is round {number}, the last is {last}. The section "What the readers found" says what was changed.
The first report of this reader comes with this text. Check that each blocker in it is gone, and
read what was added to solve it. Do not look for new wishes in what already passed.
"""


def plan_path(given: str) -> Path | None:
    """A plan's file, or None outside docs/plans/, where the gate would not accept it."""
    path = (ROOT / given).resolve()
    return path if path.is_relative_to((ROOT / PLANS).resolve()) else None


def template() -> str:
    parts = ["# Plan: <feature>\n\nStatus: draft\n"]
    for title, hint in SECTIONS.items():
        parts.append(f"## {title}\n")
        if title == "How it fits what is there":
            rows = [f"| {name} | <{' / '.join(ANSWERS)}> | <what happens> |" for name in FEATURES]
            parts.append("\n".join(["| Feature | Answer | What happens |", "|---|---|---|", *rows]))
        elif title == "What the readers found":
            parts.append("\n".join(f"- {name}: <pass, or open: the question it became>"
                                   for name in READERS))
        else:
            parts.append(f"<{hint}>")
        parts[-1] += "\n"
    return "\n".join(parts)


def sections_of(text: str) -> dict[str, str]:
    """The text under each `## ` heading; a `## ` inside a code block is not a heading."""
    found: dict[str, list[str]] = {}
    title, fenced = "", False
    for line in text.splitlines():
        if line.lstrip().startswith("```"):
            fenced = not fenced
        if line.startswith("## ") and not fenced:
            title = line[3:].strip()
            found[title] = []
        elif title:
            found[title].append(line)
    return {name: "\n".join(lines).strip() for name, lines in found.items()}


def steps_of(text: str) -> list[int]:
    """The numbers of the plan's steps, a pull request each."""
    lines = sections_of(text).get("The steps", "")
    return [int(number) for number in re.findall(r"^(\d+)\. [^\s<]", lines, re.M)]


def plan_problems(text: str) -> list[str]:
    """What the plan still lacks before it can be shown to the user."""
    sections = sections_of(text)
    hints = {f"<{hint}>" for hint in SECTIONS.values()}
    found = [f"no '## {title}', or nothing in it" for title in SECTIONS
             if not sections.get(title) or sections[title] in hints]
    steps = steps_of(text)
    written = sections.get("The steps") and sections["The steps"] not in hints
    if written and (not steps or steps != list(range(1, len(steps) + 1))):
        found.append("'## The steps': a line `1. <what this pull request adds>` for each, in order")
    rows = {}
    for line in sections.get("How it fits what is there", "").splitlines():
        cells = [cell.strip() for cell in re.split(r"(?<!\\)\|", line.strip().strip("|"))]
        rows[cells[0]] = cells[1:]
    for name in FEATURES:
        answer, *why = rows.get(name) or [""]
        if answer.lower() not in ANSWERS:
            found.append(f"table row '{name}': answer with one of: {', '.join(ANSWERS)}")
        elif not any(why) or why[0].startswith("<"):
            found.append(f"table row '{name}': say what happens")
    for name in READERS:
        if not re.search(rf"^- {name}: (pass|open: \S)",
                         sections.get("What the readers found", ""), re.M):
            found.append(f"reader '{name}': `- {name}: pass`, or `- {name}: open: <the question>`")
    return found


def approved(text: str) -> bool:
    return bool(re.search(r"^Status: approved by the user on \d{4}-\d\d-\d\d\b", text, re.M))


def problems_of_map(data: dict[str, object]) -> list[str]:
    """What a coverage map says of its plan: the plan's file, or why it needs none."""
    plan = str(data.get("plan") or "")
    if not plan:
        if len(str(data.get("no_plan") or "").strip()) >= 15:
            return []
        return ['say which plan it builds, `plan = "docs/plans/<feature>.md"`, or why it needs '
                'none, `no_plan = "a bug fix: <which>"` (docs/factory/planning.md)']
    path = plan_path(plan)
    if path is None or not path.is_file():
        return [f"plan {plan}: no such file in {PLANS}"]
    text = path.read_text()
    found = [f"plan {plan}: {problem}" for problem in plan_problems(text)]
    if data.get("step") not in steps_of(text):
        found.append(f"plan {plan}: say which of its steps this pull request is, `step = 1`")
    if not approved(text):
        found.append(f"plan {plan}: the user has not approved it. Show it to them; when they do, "
                     "write `Status: approved by the user on <date>`")
    return found


def main(argv: list[str]) -> int:
    if len(argv) == 2 and argv[0] in ("new", "check"):
        path = plan_path(argv[1])
        if path is None:
            print(f"a plan is a file in {PLANS}, not {argv[1]}")
            return 1
        if argv[0] == "check":
            if not path.is_file():
                print(f"no such file: {path}")
                return 1
            found = plan_problems(path.read_text())
            print("\n".join(found) or "the plan is complete: show it to the user")
            return 1 if found else 0
        if path.exists():
            print(f"{path} is already there")
            return 1
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(template())
        return 0
    if len(argv) in (3, 4) and argv[0] == "prompt" and argv[1] in READERS:
        print(PROMPT.format(plan=argv[2], reader=READERS[argv[1]]))
        number = int(argv[3]) if len(argv) == 4 else 1
        if number > MAX_ROUNDS:
            print(f"There are {MAX_ROUNDS} rounds; what is still open is a question for the user.",
                  file=sys.stderr)
            return 1
        if number > 1:
            print(LATER.format(number=number, last=MAX_ROUNDS))
        return 0
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
