# Multi-Agent Shared-Memory System

ForgeHacks December 2026 · Open Innovation

One entry point. A team of AI agents that share one distilled memory, dispatch by verified model strength, and run on free cloud capacity first.

## The problem
Working with many AI tools means re-explaining context to each one, weak models quietly doing heavy work, and paid quota burning on tasks free capacity could handle.

## What it does
- Single-entry dispatch: the user talks to one coordinator; specialist agents receive complete briefs (goal, red lines, real-object alignment, acceptance criteria).
- Shared memory read once: rules and context are distilled into each agent's own memory; later checks only read increments.
- Strong-model routing: every worker's actual configured model is verified before dispatch; heavy work only goes to strong models.
- Free-cloud-first: claimed free GPUs, servers and model quota are scheduled before the local PC; expiring quota is spent first.
- Evidence-based acceptance: same-camera comparison against the previous version, three-column verdict (improved / not good enough / regressed).
- Watchers: class sign-in monitoring, teacher-feedback listening, account-safety and network-exit checks with immediate alerts.

## Real use
Built and used daily by a first-year Digital Economics student in Changsha: coursework sign-ins, a competition product-design pipeline (3D modeling and rendering on free cloud GPUs), and content production.

## Demo
3-minute demo video: coming before the Dec 27, 2026 12:00 PM ET deadline.

## Team
Solo: Bowen Shen (Hunan Women's University, Digital Economics 2026).

## License
MIT
