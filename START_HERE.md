# START HERE (Hinglish guide)

Yeh folder ek **handoff package** hai. Matlab agar ek AI ke tokens khatam ho jayein, ya aap koi aur AI use karna chaho, toh aap yahin se bina kuch khoye aage badh sakte ho.

## Is folder mein kya hai

| File | Kaam |
|---|---|
| `docs/00_AI_CONTEXT.md` | AI ko sabse pehle yeh padhna hai: project kya hai, rules, aur design decisions |
| `docs/05_PROGRESS.md` | **Abhi kahan tak kaam hua, aur agla step kya hai.** Har session ke baad update karo |
| `docs/02_API_SPEC.md` | Har endpoint ka exact input/output, error codes, webhook format |
| `docs/03_IMPLEMENTATION_PLAN.md` | Week 1-6 ka step-by-step plan, classes ke naam, key code, "done when" |
| `docs/04_TESTING.md` | Saare test cases (unit, integration, manual, chaos, load) |
| `docs/06_AI_PROMPTS.md` | Copy-paste prompts: naya chat shuru karna, code likhwana, error fix, review |
| `docs/COMPLETE_GUIDE.md` | Lamba background guide (requirements, architecture, interview prep) |
| `docs/decisions.md` | Aapke design decisions ka log (README ke liye) |
| `SETUP.md` | Laptop par install aur run karne ke steps |
| `PROJECT_HANDOFF.md` (zip ke bahar bhi mila) | Upar ke core docs ek hi file mein, kisi bhi AI chat mein paste karne ke liye |

## Kisi bhi AI ke saath kaam kaise shuru karein (5 steps)

1. Naya chat kholo (ChatGPT, Gemini, Claude, Copilot, jo bhi).
2. Zip upload karo. Agar upload nahi hota, toh `PROJECT_HANDOFF.md` ka content paste karo.
3. `docs/06_AI_PROMPTS.md` se **Prompt A** paste karo. AI summary aur "current step" batayega.
4. Phir **Prompt B** se step-by-step code likhwao. Jo files change honi hain woh AI ko do.
5. Code apne laptop par chalao, `mvn verify` se test karo, phir `docs/05_PROGRESS.md` update karo.

## Zaroori aadatein

- **Har session ke end mein** `05_PROGRESS.md` update karo. Yahi file AI ki "memory" hai.
- **Har chhote step ke baad git commit** karo.
- AI ne jo code diya woh **khud chalao**. "Yeh chal jayega" par bharosa mat karo.
- Har design decision samjho. Interview mein yahi poochha jayega.
- Agar AI ulta-seedha karne lage: `docs/06_AI_PROMPTS.md` ke last section ka "drift" wala message bhejo.

## Abhi ka status

- Scaffold ban chuka hai, lekin **abhi tak laptop par compile nahi hua.** Sabse pehle `SETUP.md` follow karke `mvn verify` chalao.
- Agla kaam: `docs/05_PROGRESS.md` ka "Current step".
