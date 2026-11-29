# 06 · Prompt Templates (copy-paste into ANY AI)

How to use: start a new chat with **Prompt A**, attach/paste the files it names, then use **Prompt B** for each task. After the AI answers, save its code, run the tests yourself, then update `05_PROGRESS.md`.

> Tip: if the AI has file upload, upload the whole project zip. If it only takes text, paste `PROJECT_HANDOFF.md` (the combined file) and, for the task at hand, the source files you want changed.

---

## Prompt A: Start / resume a project (paste first in every new chat)
```
You are a senior Java backend engineer pairing with me on a project.
I will give you the project's handoff documents. They are the single source of truth;
you have no memory of earlier chats.

1. Read the documents carefully (00_AI_CONTEXT, 05_PROGRESS, 02_API_SPEC, 03_IMPLEMENTATION_PLAN, 04_TESTING).
2. Follow section "Rules for the AI assistant" in 00_AI_CONTEXT exactly.
3. Reply with ONLY: (a) a 5-line summary of the project, (b) the current step from 05_PROGRESS,
   (c) the list of files you'd need to see before starting that step.
Do not write code yet.
```

## Prompt B: Implement the next step
```
Current step: <e.g. "Week 1 · 1.4 Admin tenant CRUD">.
Here are the existing files you need: <paste or attach>.
Implement exactly this step per 03_IMPLEMENTATION_PLAN and 02_API_SPEC.
Output, in order:
1. The full content of every new/changed file, each with its path.
2. Any pom.xml / application.yml additions.
3. The tests from 04_TESTING for this step (full code).
4. The exact commands to run and the expected output.
5. A 3-line explanation of the key design choices (so I can explain them in an interview).
6. An updated section for 05_PROGRESS.md.
If something in the docs is ambiguous or conflicts with the code, ask me before guessing.
```

## Prompt C: Fix a failing build/test
```
The build/test fails. Context: step <x.y>.
Command run: <command>
Full error output:
<paste the whole stack trace>
Relevant files: <paste>
Find the root cause (not just the symptom), propose the minimal fix, show the changed code,
and tell me how to verify. Do not refactor unrelated code.
```

## Prompt D: Review my code before I commit
```
Review the following code against 00_AI_CONTEXT (decisions D1-D17, conventions) and 03_IMPLEMENTATION_PLAN.
Check specifically: correctness under failure (crash/retry/duplicate), concurrency, SQL injection,
secret/payload logging, SSRF, resource leaks, missing tests.
List findings as: severity (high/med/low) · file:line · problem · fix.
Do not rewrite the code unless a finding requires it.
<paste code>
```

## Prompt E: Explain it for the interview
```
Based on the code I just wrote for <feature>, give me:
1. A 60-second explanation.
2. The 5 hardest follow-up questions an interviewer could ask, with strong answers.
3. The trade-offs and what I'd change at 10x scale.
Use the project's actual design decisions (00_AI_CONTEXT D1-D17), not generic answers.
```

## Prompt F: Final README / LinkedIn post
```
Using docs/ and these real results (<paste k6 summary, test count, screenshots list>),
write: (1) the final README.md, (2) a LinkedIn post. Constraints: honest, "inspired by Svix,
built for learning", only use numbers I provided, no claims of production use.
```

---

## Checklist when switching AI mid-project
1. Save everything the old AI produced into the repo and commit.
2. Run `mvn verify` and note the result in `05_PROGRESS.md`.
3. Update the "Current step" and add a Session log entry.
4. Open a **new chat** with the new AI and paste Prompt A + the docs.
5. Give it only the files relevant to the current step (smaller context = better answers).
6. After each task: run tests yourself. Do not trust "this should work".

## If the AI starts drifting
Say: `Stop. Re-read 00_AI_CONTEXT.md section 5 (design decisions) and section 8 (rules). Your last answer violated <D#/rule>. Redo it.`
