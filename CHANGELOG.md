# Changelog

<!-- sr:release 0.87.0 -->
## 0.87.0 (2026-12-17)

### Features

- preserve tool schema catalogs for recorded replay (#294) ([ca9da15](https://github.com/urmzd/humagen-sdk/commit/ca9da15c7a628e0f928a81487ceacf47db10c98b))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.86.2...v0.87.0)


<!-- sr:release 0.86.2 -->
## 0.86.2 (2026-12-17)

### Bug Fixes

- **selector**: bound deferred discovery windows and parked replay (#293) ([5b21c89](https://github.com/urmzd/humagen-sdk/commit/5b21c896f7983d87e0d729ece1a8ded58e6be567))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.86.1...v0.86.2)


<!-- sr:release 0.86.1 -->
## 0.86.1 (2026-12-17)

### Bug Fixes

- enforce node isolation and bound event scans during upgrades (#292) ([0197200](https://github.com/urmzd/humagen-sdk/commit/0197200cbb396564486899b930198fcba0072f20))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.86.0...v0.86.1)


<!-- sr:release 0.86.0 -->
## 0.86.0 (2026-12-16)

### Features

- **native**: let a host choose the tools each step offers (#291) ([f0b21d1](https://github.com/urmzd/humagen-sdk/commit/f0b21d14ec53ff18ae762c92273eda92fe6a5645))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.85.0...v0.86.0)


<!-- sr:release 0.85.0 -->
## 0.85.0 (2026-12-16)

### Features

- **runtime**: let a host add native options per request (#289) ([5343bdf](https://github.com/urmzd/humagen-sdk/commit/5343bdfb3ab572fb3bd94bce95d8e921822de507))

### Bug Fixes

- **sandbox**: leave nothing behind when a docker start is cancelled (#290) ([a0ca6f6](https://github.com/urmzd/humagen-sdk/commit/a0ca6f6e0e169262e4ec14615f106fde400cff9b))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.84.1...v0.85.0)


<!-- sr:release 0.84.1 -->
## 0.84.1 (2026-12-16)

### Bug Fixes

- **runtime**: keep a forced answer marked in Sandbox.Turn's result (#288) ([bb8838b](https://github.com/urmzd/humagen-sdk/commit/bb8838b8b4477ede545df837d05adc6dd2ff74b0))

### Misc

- use anyshot and anycontext, the new tool names (#286) ([4623e0c](https://github.com/urmzd/humagen-sdk/commit/4623e0c6d88270f461a2f41f9f76d887634a8381))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.84.0...v0.84.1)


<!-- sr:release 0.84.0 -->
## 0.84.0 (2026-12-16)

### Features

- **native**: give a turn's last step to wrap-up with chosen tools (#285) ([e280634](https://github.com/urmzd/humagen-sdk/commit/e280634ede51d82654471c807e5c36ac4d3edace))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.83.0...v0.84.0)


<!-- sr:release 0.83.0 -->
## 0.83.0 (2026-12-15)

### Features

- **bus**: let a consumer group split a tenant into parts (#284) ([a78d569](https://github.com/urmzd/humagen-sdk/commit/a78d569b17964799aefabbe1ed60b746318a471e))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.82.0...v0.83.0)


<!-- sr:release 0.82.0 -->
## 0.82.0 (2026-12-15)

### Features

- **sandbox**: Kubernetes isolate driver, a pod per instance (#283) ([f0f0159](https://github.com/urmzd/humagen-sdk/commit/f0f01590625811ac5b523f915c6033f41a87c573))

### Performance

- **bus**: publish a workspace's events without one lock (#282) ([2ce4b62](https://github.com/urmzd/humagen-sdk/commit/2ce4b62eeea5d34b3a1b6b65a7095cf38964e56f))

### Misc

- **deps**: bump github.com/google/jsonschema-go from 0.4.3 to 0.4.4 (#275) ([f8b3558](https://github.com/urmzd/humagen-sdk/commit/f8b3558b40b1989fa71247eab67b8b7718793a2b))
- **deps**: bump golang.org/x/sys from 0.50.0 to 0.51.0 (#277) ([f1ec82f](https://github.com/urmzd/humagen-sdk/commit/f1ec82f9eb759c98fc5154cd650e7a1420cca767))
- **deps**: bump github.com/coder/websocket from 1.8.15 to 1.8.16 (#279) ([1b4e3ad](https://github.com/urmzd/humagen-sdk/commit/1b4e3adac363808920960a98410d730a707f2c1b))
- **deps**: bump go.opentelemetry.io/otel from 1.47.0 to 1.48.0 (#278) ([7a07649](https://github.com/urmzd/humagen-sdk/commit/7a07649293b566cfd9662fe29373eee2422a6727))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.81.2...v0.82.0)


<!-- sr:release 0.81.2 -->
## 0.81.2 (2026-12-14)

### Bug Fixes

- **anthropic**: preserve tool input objects across approval replay (#280) ([d6188fb](https://github.com/urmzd/humagen-sdk/commit/d6188fbfad5933c9319d977e90a8008b07c63bdb))

### Refactoring

- retire the saige and fiber names, keep readers for stored data (#274) ([40f415d](https://github.com/urmzd/humagen-sdk/commit/40f415d49b350a5d4194bc75543e51c75e224f44))

### Misc

- allow time for Colima setup and conformance on Intel macOS (#281) ([b29441d](https://github.com/urmzd/humagen-sdk/commit/b29441d1b91ffa2afc6779b34bcbf046d8e8cc30))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.81.1...v0.81.2)


<!-- sr:release 0.81.1 -->
## 0.81.1 (2026-12-13)

### Bug Fixes

- **runtime**: verify pinned policies against their current content (#273) ([c3896b3](https://github.com/urmzd/humagen-sdk/commit/c3896b348718d34854a2d7f4df902b081c2343c4))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.81.0...v0.81.1)


<!-- sr:release 0.81.0 -->
## 0.81.0 (2026-12-11)

### Features

- **turn**: each model in a chain runs at its own reasoning effort (#270) ([177810b](https://github.com/urmzd/humagen-sdk/commit/177810b826663700bce88e71647cf1b018eab5bf))
- **bus**: dead events, lag and a retrying handler; system event types (#272) ([1c444f0](https://github.com/urmzd/humagen-sdk/commit/1c444f0bafd55e1fadc02a511e303aea713aa0dd))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.80.0...v0.81.0)


<!-- sr:release 0.80.0 -->
## 0.80.0 (2026-12-11)

### Breaking

- slim the SDK to building blocks and finish the Humagen rename (#271) ([a36222b](https://github.com/urmzd/humagen-sdk/commit/a36222b6c33a25e25aa9acb8362b3ac180316d75))

### Features

- **platformclient**: add an SDK client for hosted and local Humagen servers (#268) ([2ddfe09](https://github.com/urmzd/humagen-sdk/commit/2ddfe09e102124a36a50248465edfdbb6cd0f67c))

### Bug Fixes

- **platformclient**: clearer server errors, canonical addresses and a graceful Windows stop (#269) ([76f074a](https://github.com/urmzd/humagen-sdk/commit/76f074add39a8b877a02a48987c4c2240735d8ca))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.79.0...v0.80.0)


<!-- sr:release 0.79.0 -->
## 0.79.0 (2026-12-10)

### Features

- **github**: open drafts from pinned session branches (#266) ([9804116](https://github.com/urmzd/humagen-sdk/commit/9804116227bf94d920eec8ef350d79efe5325a69))

### Misc

- **deps**: bump github.com/charmbracelet/lipgloss (#255) ([3f5fe96](https://github.com/urmzd/humagen-sdk/commit/3f5fe96acdde693a6a3147724e8f011ae3e0d3cb))
- **deps**: bump github.com/charmbracelet/bubbles from 1.0.0 to 1.0.1 (#257) ([4e96976](https://github.com/urmzd/humagen-sdk/commit/4e96976535345d77c20c383a67e9203d6ca830cb))
- **deps**: bump google.golang.org/genai from 1.79.1 to 1.80.0 (#258) ([360900a](https://github.com/urmzd/humagen-sdk/commit/360900a1790ba17f2c53f7ffebdcc75aaf9ce463))
- **deps**: bump github.com/charmbracelet/glamour from 1.0.0 to 1.0.1 (#256) ([41b066e](https://github.com/urmzd/humagen-sdk/commit/41b066e220554783da39f08ea9a7fc34aa40e190))
- **deps**: bump github.com/openai/openai-go/v3 from 3.108.0 to 3.111.0 (#254) ([746462f](https://github.com/urmzd/humagen-sdk/commit/746462f6d51844ae124233044029f694de561cae))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.78.0...v0.79.0)


<!-- sr:release 0.78.0 -->
## 0.78.0 (2026-12-09)

### Features

- **eval**: replay recorded tool outcomes (#264) ([0177053](https://github.com/urmzd/humagen-sdk/commit/01770536f3a6a98558b0d2f5a61423701e7a58d7))

### Misc

- update the SDK orchestration references (#265) ([8d397c1](https://github.com/urmzd/humagen-sdk/commit/8d397c112e3a9e22de0dac6d151a8da3b5d5bbca))
- update the SDK guide and installer references (#263) ([b1a75f1](https://github.com/urmzd/humagen-sdk/commit/b1a75f19361ba6e24a8d95454b631ddd48d9258a))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.77.0...v0.78.0)


<!-- sr:release 0.77.0 -->
## 0.77.0 (2026-12-08)

### Breaking

- migrate imports to the Humagen SDK module (#262) ([ecb0e4a](https://github.com/urmzd/humagen-sdk/commit/ecb0e4ae8553135968293e399cd842314e33c746))

### Misc

- present Saige as the Humagen SDK (#261) ([4cfcd99](https://github.com/urmzd/humagen-sdk/commit/4cfcd99f915c988b05211ff17457ffcbf28d03af))

[Full Changelog](https://github.com/urmzd/humagen-sdk/compare/v0.76.0...v0.77.0)


<!-- sr:release 0.75.0 -->
## 0.75.0 (2026-12-05)

### Breaking

- cut over to canonical Saige package and runtime names (#230) ([356a86c](https://github.com/urmzd/saige/commit/356a86c58b3dda414af71f2a071580dc9e6b589d))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.74.0...v0.75.0)


## Unreleased

### Breaking changes

- Rename `saige/flow/...` to `saige/orchestration/...` and `agent/durable/anchor` to `agent/durable/workflow`. Change import paths in callers. The moved packages keep their functionality.
- Replace the Fiber namespace in database objects, event sources and durable run records with `orchestration`. Use `durable.workflow.*` for workflow error codes and `sandbox` for sandbox labels, sockets and proxy identity.
- Drain pending runs and stop all workers before upgrading. Start with a new schema, or migrate existing data offline. The new runtime has no migration or alias for the retired namespaces.

## 0.74.0 (2026-12-03)

### Features

- **sandbox**: verify Docker isolation before leasing (#229) ([f8f1fa1](https://github.com/urmzd/saige/commit/f8f1fa18298ea00aec9f9a1ab4b3721724a22a9a))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.73.0...v0.74.0)


## 0.73.0 (2026-12-03)

### Features

- **flow**: preserve retrieved source identity in typed citations (#228) ([f8da247](https://github.com/urmzd/saige/commit/f8da2479a64bb22f55c8a6a49cabbed4dd7fe83f))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.72.0...v0.73.0)


## 0.68.0 (2026-12-03)

### Features

- meter provider web search fees (#220) ([c7ed9c6](https://github.com/urmzd/saige/commit/c7ed9c61885e5f82d2d4943cdd3744343890b131))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.67.0...v0.68.0)


## 0.67.0 (2026-12-03)

### Features

- one message model for run events (stage 1) (#219) ([a468cb0](https://github.com/urmzd/saige/commit/a468cb0f465100b77a401fcf35d220f72294cb6a))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.66.0...v0.67.0)


## 0.65.3 (2026-12-03)

### Bug Fixes

- **catalog**: OpenAI image models take PDF input (#216) ([f2c399a](https://github.com/urmzd/saige/commit/f2c399a8a335cdb6edf79dfafd3139c1edf826a9))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.65.2...v0.65.3)


## 0.65.1 (2026-12-02)

### Bug Fixes

- **catalog**: current Gemini 4 rates, Vertex cyber models, and missing OpenAI rows (#213) ([e1ec844](https://github.com/urmzd/saige/commit/e1ec844f70f75d7f0426f0e333a7140a6ee79d02))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.65.0...v0.65.1)


## 0.65.0 (2026-12-02)

### Features

- **provider**: workload identity federation for the anthropic and openai adapters (#212) ([52f72e7](https://github.com/urmzd/saige/commit/52f72e755ac3bd5647a3946ce7f4e9a0de6ee498))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.64.0...v0.65.0)


## 0.64.0 (2026-12-02)

### Features

- **projectcontext**: project filtered native reader files (#211) ([a68d32d](https://github.com/urmzd/saige/commit/a68d32d4472095e0f7d47c8fd7a27b1296643be8))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.63.0...v0.64.0)


## 0.59.0 (2026-12-02)

### Features

- **flow**: a request's ephemeral context reaches its turn and never the thread (#206) ([39ee843](https://github.com/urmzd/saige/commit/39ee843f329af05383e048026e3d6adeffbb83da))

### Bug Fixes

- **github**: refuse a hex ref shorter than 7, count the directories a path makes (#205) ([3002205](https://github.com/urmzd/saige/commit/3002205afe59e4c2c10f31202d8b05f82e1e741d))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.58.0...v0.59.0)


## 0.58.0 (2026-12-02)

### Features

- **github**: read one commit of a repository as plain files (#204) ([20ef8b1](https://github.com/urmzd/saige/commit/20ef8b10d718743a61d2e173bf8025b4afb714da))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.57.1...v0.58.0)


## 0.57.1 (2026-12-01)

### Bug Fixes

- **tools**: name the offered tools on an unknown call, read the own session, strip Gemini's default_api: prefix (#201) ([2797ab3](https://github.com/urmzd/saige/commit/2797ab3ffad1a6d608b28a3a02015bc82e5f40c6))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.57.0...v0.57.1)


## 0.57.0 (2026-11-30)

### Features

- **flow**: a step limit per agent and a forced final answer at the limit (#200) ([984f9a0](https://github.com/urmzd/saige/commit/984f9a089ee0ecd2c2a77fb024929daf168f039a))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.56.3...v0.57.0)


## 0.56.3 (2026-11-29)

### Bug Fixes

- **sandbox**: stop the gVisor conformance flake (#194) ([1d75b31](https://github.com/urmzd/saige/commit/1d75b31795fc0849dfcafde55bbd2dc69f82bec3))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.56.2...v0.56.3)


## 0.56.2 (2026-11-29)

### Bug Fixes

- **agent**: run a tool with the decoded value of a JSON string sent for an array or object argument (#195) ([96187d1](https://github.com/urmzd/saige/commit/96187d1370dd74548a4022276982f87a100cb270))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.56.1...v0.56.2)


## 0.56.1 (2026-11-29)

### Bug Fixes

- **catalog**: price every Claude row, and give Claude Opus 4.5 its own (#193) ([26e7c90](https://github.com/urmzd/saige/commit/26e7c90be20c64fda1f8279cd352cb74faa1a6b6))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.56.0...v0.56.1)


## 0.56.0 (2026-11-28)

### Features

- **flow**: report tool argument progress; fail an empty truncated turn (#192) ([d26b5b7](https://github.com/urmzd/saige/commit/d26b5b7c9203d741d08ffc1aa827730f9371145b))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.55.0...v0.56.0)


## 0.55.0 (2026-11-26)

### Breaking

- **definition**: native discovery for tools, skills and agents (#191) ([25697a9](https://github.com/urmzd/saige/commit/25697a9ca01fb3a37ea3a0cea701f0610c731790))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.54.0...v0.55.0)


## 0.54.0 (2026-11-26)

### Breaking

- **rag**: hybrid and chunked by default, with retrieval ranking fixes (#162) ([8915e9a](https://github.com/urmzd/saige/commit/8915e9a498a3d3a08d20631eed44bbb725157785))

### Features

- **mcp**: pin approved tools and withhold ones a server rewrites (#175) ([930c6e3](https://github.com/urmzd/saige/commit/930c6e371f8229640032dadb6a6f0211c8eae6f4))

### Misc

- **deps**: bump github.com/coder/acp-go-sdk from 0.13.5 to 0.20.0 (#181) ([bbece44](https://github.com/urmzd/saige/commit/bbece447dc9056c1c07ed8bbcaf1e5e0986f2b62))
- **bench**: add cross-framework agent benchmark (#167) ([73057f9](https://github.com/urmzd/saige/commit/73057f932b302f0743b998bbd5b1abbf151b1264))
- **deps**: bump golang.org/x/net from 0.62.0 to 0.63.0 (#184) ([5b627c8](https://github.com/urmzd/saige/commit/5b627c8baa18e79713328dd805f6348583cf3f56))
- **deps**: bump github.com/openai/openai-go/v3 from 3.98.0 to 3.105.0 (#183) ([2d6db31](https://github.com/urmzd/saige/commit/2d6db31092e60ff7ac17b50f553d6ab16a27d11c))
- **deps**: bump github.com/jackc/pgx/v5 from 5.12.0 to 5.13.0 (#179) ([8e9b332](https://github.com/urmzd/saige/commit/8e9b332a10b92c00ef73a068afa15c7260030ad0))
- **deps**: bump actions/setup-python from 6 to 7 (#180) ([8f7685a](https://github.com/urmzd/saige/commit/8f7685aeccedaaf6475c8dbd98a1417911b6643e))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.53.0...v0.54.0)


## 0.53.0 (2026-11-24)

### Features

- **github**: carry user IDs and read a pull request's commits ([39e2843](https://github.com/urmzd/saige/commit/39e2843666df841f9938b2df7f77aac268cf4429))
- **github**: let the host dismiss the app's own review ([b3f9558](https://github.com/urmzd/saige/commit/b3f95580c7b7c004a3245c5ba9189c7a6882d1ba))
- **github**: let a host hook approve through the review sink ([6bab03d](https://github.com/urmzd/saige/commit/6bab03d9596a583dc0d2a6c89c88bb6402355264))

### Bug Fixes

- **github**: bound each approval confirmation step and keep the hook's reviews with the delivery state ([f56e520](https://github.com/urmzd/saige/commit/f56e520977a841bb977d3118839159eed90df801))
- **github**: confirm a recovered approval, detach confirmation from the delivery, and source required checks ([f8ebdbb](https://github.com/urmzd/saige/commit/f8ebdbb1d7b01f982b86255075b1f0b30805b280))
- **github**: confirm a posted approval against the app's reviews, read check suites and commit verification ([5e8b020](https://github.com/urmzd/saige/commit/5e8b0202d59c608db817fac8b84a90405ee31505))
- **github**: base the approval check rule on the app, and expose reviews and commit authorship ([a29d523](https://github.com/urmzd/saige/commit/a29d52382a647f99bbd2b1a3eb84c2c6ac664eed))
- **github**: recover only the app's bot review ([dc9fab8](https://github.com/urmzd/saige/commit/dc9fab8a20bc3470b1ee813c2e46a540d65d8126))
- **github**: own a review only by the app's bot account ([634a40f](https://github.com/urmzd/saige/commit/634a40f0d8dc5f730d1217785c27fc9efbd45da4))
- **github**: scope the own check to this app and run ([e1f622e](https://github.com/urmzd/saige/commit/e1f622e0881ffad14ee9cda5ac51de50d2dc2982))
- **github**: tighten host approvals and the commit checks read ([714c4e1](https://github.com/urmzd/saige/commit/714c4e122f8f3d02817f6728dc1eaf0a7071f805))

### Refactoring

- **github**: pass the approval hook a copy and keep recovery under the complexity bound ([f8cad7f](https://github.com/urmzd/saige/commit/f8cad7f38734fa00ea8c3cb001140847f75887c8))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.52.2...v0.53.0)


## 0.52.2 (2026-11-24)

### Bug Fixes

- **flow**: keep flow tests off the agent loop and widen GitHub title escaping ([5a7d090](https://github.com/urmzd/saige/commit/5a7d0907fc02d658572d00011289b46e343d7d1b))
- **flow**: match nested citations after the run agent's and escape GitHub titles ([3783b55](https://github.com/urmzd/saige/commit/3783b5516de1b6bfbe8cef4ba9b385e6c0ea572a))
- **flow**: link only http and https footnotes and match top-level citations ([ecb9a36](https://github.com/urmzd/saige/commit/ecb9a36a97cfbf52ac8ce3bd32f81ffafaec84e8))
- **flow**: list only the sources an answer cites on surfaces ([fa2469d](https://github.com/urmzd/saige/commit/fa2469d57011b770fbfd0c6032f78aac5c40e35c))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.52.1...v0.52.2)


## 0.52.1 (2026-11-24)

### Bug Fixes

- **flow/runtime**: journal each request as it was asked ([4b60f2c](https://github.com/urmzd/saige/commit/4b60f2c12e310b1eb4a06d7097bc1713ddf3b308))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.52.0...v0.52.1)


## 0.52.0 (2026-11-24)

### Features

- **github**: typed read refusals, ReadComments and read hook tests ([a3eefd7](https://github.com/urmzd/saige/commit/a3eefd7ea3e6ab02faecd49499a4e9c1d57fbaf8))
- **github**: MayRead and ReadRefused read hooks; refuse ambiguous read arguments (WIP) ([9620145](https://github.com/urmzd/saige/commit/9620145ffdb6763efce1f470368f4ee4ee5531dd))

### Bug Fixes

- **github**: read a redirect's repository from its escaped path ([f1ab0d0](https://github.com/urmzd/saige/commit/f1ab0d0c9126e044be64d9cfb8e15768ecbde7fb))
- **github**: give the read hooks lower-case names ([8ab4c05](https://github.com/urmzd/saige/commit/8ab4c051309756d63e5f6238f1a117bff7dd5685))
- **github**: ask the read hooks for a redirected read's target ([c1aab8c](https://github.com/urmzd/saige/commit/c1aab8c9abe6b7cd0af87381822b65a6b803d2f1))
- **github**: answer a cross-source read where it was named; bound references ([b93f83b](https://github.com/urmzd/saige/commit/b93f83bb6c54d61905557963769e56efa62ea8a6))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.51.0...v0.52.0)


## 0.50.0 (2026-11-23)

### Features

- **github**: read a repository with github_read_context ([d3a03f7](https://github.com/urmzd/saige/commit/d3a03f7deaabc8ec06d410d5843a2993e8c34fc1))

### Bug Fixes

- **github**: mark read results as untrusted data; read owner/repo#N and .git ([cfe6350](https://github.com/urmzd/saige/commit/cfe63502e7fd0273cf922c55d4cfde87705e0530))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.49.0...v0.50.0)


## 0.49.0 (2026-11-22)

### Features

- **mcp**: ParseInputSchema refuses a tool schema it cannot represent exactly (#177) ([b22bf49](https://github.com/urmzd/saige/commit/b22bf49e4f059a4bce4149d8e626e55b9f9c384e))

### Misc

- **showcase**: legible hero and dark-mode card image (#178) ([d73aa78](https://github.com/urmzd/saige/commit/d73aa7878665f10733779775d3045d5a6f269736))
- **showcase**: recapture agent demo with current saige (#176) ([e45bc7c](https://github.com/urmzd/saige/commit/e45bc7cdb605d6969b860a5235a4384183c23e8b))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.48.0...v0.49.0)


## 0.48.0 (2026-11-21)

### Features

- **agent**: Prompt runs one text message, with an offline quickstart (#161) ([9301120](https://github.com/urmzd/saige/commit/930112046568680d8609d6718fc6706aa83fd9f2))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.47.0...v0.48.0)


## 0.46.1 (2026-11-20)

### Bug Fixes

- **flow**: a write the surface refuses as undeliverable is not retried (#171) ([dd9e7a9](https://github.com/urmzd/saige/commit/dd9e7a9dda3494e084fa18f3c5ab8c93d0fc5f89))

### Misc

- publish the guide through docs.urmzd.com (#170) ([80e24cd](https://github.com/urmzd/saige/commit/80e24cd4a7cf1233db9987f8d7920905ca8b8385))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.46.0...v0.46.1)


## 0.46.0 (2026-11-20)

### Features

- **catalog**: add the latest models, Fireworks and Groq as hosted vendors (#168) ([0c05b1b](https://github.com/urmzd/saige/commit/0c05b1bd9a0f1f649c39662d768000cfcc08f4e0))

### Misc

- scope the verify skill to the saige repo (#169) ([30e8b60](https://github.com/urmzd/saige/commit/30e8b60cac8361c8773ed0633fee9976a119e2f9))
- apply the shared guide typography and project mark (#159) ([6a4675f](https://github.com/urmzd/saige/commit/6a4675ff7b39f75a776c7d61defcd9b6df97bc19))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.45.2...v0.46.0)


## 0.45.2 (2026-11-20)

### Bug Fixes

- **anthropic**: ask for summarized thinking with adaptive effort (#157) ([dddcc83](https://github.com/urmzd/saige/commit/dddcc831692c1a0c9fca99c860181aa34d54327c))

### Misc

- teach a first tool call in a searchable Saige guide (#158) ([fac987f](https://github.com/urmzd/saige/commit/fac987fe84f1011af0d6d9d5c381d70afde1964c))
- **deps**: bump cloud.google.com/go/auth from 0.24.1 to 0.24.4 (#153) ([75a84b9](https://github.com/urmzd/saige/commit/75a84b9a98320400870c69e217d7a9731dd0fa99))
- **deps**: bump github.com/bmatcuk/doublestar/v4 from 4.10.3 to 4.10.4 (#135) ([38d93fb](https://github.com/urmzd/saige/commit/38d93fb47170136b4f5ee0811f16b1d9be2e55cb))
- **deps**: bump github.com/spf13/pflag from 1.0.10 to 1.1.0 (#155) ([d799798](https://github.com/urmzd/saige/commit/d79979802d39cb015bd10d012ca48e74966a7d30))
- **deps**: bump github.com/openai/openai-go/v3 from 3.78.0 to 3.98.0 (#154) ([93f4852](https://github.com/urmzd/saige/commit/93f48528d40630231cf44bae8e509a49f200772e))
- **deps**: bump github.com/anthropics/anthropic-sdk-go (#126) ([9da4fe6](https://github.com/urmzd/saige/commit/9da4fe6d63d4faf646f6eff5079feb45f9872f6b))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.45.1...v0.45.2)


## 0.45.1 (2026-11-18)

### Bug Fixes

- **durable**: a redelivered run the worker is executing costs no attempt (#156) ([09e6aae](https://github.com/urmzd/saige/commit/09e6aae3199bf04482839fccd8827b60a1efffd8))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.45.0...v0.45.1)


## 0.45.0 (2026-11-11)

### Breaking

- **flow**: move the GitHub and cron connectors, membership and egress into saige (#142) ([563147b](https://github.com/urmzd/saige/commit/563147b689293565ee027d2c3b3a6c4b2d102b72))

### Features

- **flow**: a host chooses which session verbs a turn is offered (#150) ([f3072a8](https://github.com/urmzd/saige/commit/f3072a8d1954a0ba5394ff3fcafd9f21d51fc50f))
- **flow**: one streamed message for a run tree (#149) ([4724c39](https://github.com/urmzd/saige/commit/4724c39ad145bd97f527aedd3b40dfc36e2986c2))
- **flow**: an agent's spec may constrain its answer to a JSON schema (#148) ([7779d87](https://github.com/urmzd/saige/commit/7779d87a265c7f4f517d681651ee8ffb3b1192b0))
- **flow**: the Slack connector hears buttons and shortcuts (#144) ([f098ab4](https://github.com/urmzd/saige/commit/f098ab4293d3bf05aa0bf25fcc88e678e20c8e07))
- **flow**: Socket Mode for the Slack connector (#143) ([80ffade](https://github.com/urmzd/saige/commit/80ffadef725950dfae1c70df33761961e28b316c))
- **flow**: move the Slack connector into saige (#141) ([e1d5da3](https://github.com/urmzd/saige/commit/e1d5da3045a626257ff0a1cd74dfcd1e6e01eeda))
- **flow**: move the event runtime and the durable turn into saige (#140) ([9eb9a7d](https://github.com/urmzd/saige/commit/9eb9a7dbf96ba1ec7573a246c422511c8ec8bb47))
- **sandbox**: move the sandbox into saige (#139) ([6d017cd](https://github.com/urmzd/saige/commit/6d017cd3234dfcdb94eadda4320c99f7b1e532e1))
- **durable**: move the durable engine into saige (#138) ([d03ddb5](https://github.com/urmzd/saige/commit/d03ddb5cd7c034f171ee1881e0518fa0838cece4))

### Bug Fixes

- **flow**: a park is announced after its questions are recorded (#152) ([630c4ff](https://github.com/urmzd/saige/commit/630c4ff809a22ea89c6d9f636c6befa0e17f938b))

### Refactoring

- **durable**: build the anchor engine on Orchagent's durable engine (#137) ([c09795c](https://github.com/urmzd/humagen-sdk/commit/c09795ca4fcb1692633b656039213edf58eac93a))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.44.0...v0.45.0)


## 0.44.0 (2026-10-30)

### Features

- **catalog**: price Gemini 3 Flash and Gemini embeddings (#133) ([a5c1878](https://github.com/urmzd/saige/commit/a5c1878a318633c3faf592530afce0c10a7ec3cc))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.43.0...v0.44.0)


## 0.43.0 (2026-10-30)

### Breaking

- **cli**: consolidate commands and add traced sessions (#132) ([fa11800](https://github.com/urmzd/saige/commit/fa118005ff3546582e7d168aab30b220868f9727))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.42.0...v0.43.0)


## 0.42.0 (2026-10-30)

### Features

- **otel**: opt-in capture of tool call arguments and results (#131) ([0b7dfca](https://github.com/urmzd/saige/commit/0b7dfca6e6b994c05b840935673068894000ffac))

### Bug Fixes

- **deps**: patch vulnerable Go dependencies (#130) ([dbb8f95](https://github.com/urmzd/saige/commit/dbb8f955801685fab79a3e4f18c60eab4daacf98))

### Misc

- split DESIGN_DECISIONS into ADRs and file docs by kind (#129) ([6263875](https://github.com/urmzd/saige/commit/6263875f3b76798948f1b1071dae27afe0e66efc))
- refocus README on standalone delivery ([19ba9bb](https://github.com/urmzd/saige/commit/19ba9bb176b6b4c5f40d56815fa0678057109e17))
- update platform references to Humagen (#125) ([41b6b44](https://github.com/urmzd/saige/commit/41b6b4439ba2a226598e001b112a1ae775edfde3))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.41.0...v0.42.0)


## 0.41.0 (2026-10-21)

### Breaking

- netguard, MCP $defs inlining and exported fallback conditions; durable wire codes are durable.anchor.* (#124) ([9524993](https://github.com/urmzd/saige/commit/9524993e046cfd21046f7428e2bf78cf1d630b56))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.40.0...v0.41.0)


## 0.40.0 (2026-10-20)

### Features

- **cli**: add saige import for Claude, Codex and Cursor skills (#123) ([617e0fa](https://github.com/urmzd/saige/commit/617e0fa4507533a55fa25be575119bc8c5e656e7))

### Misc

- **deps**: bump github.com/bmatcuk/doublestar/v4 from 4.10.2 to 4.10.3 (#121) ([a336b15](https://github.com/urmzd/saige/commit/a336b15aa91958910e411786ea5a2fdcbd0a0569))
- **deps**: bump google.golang.org/genai from 1.73.0 to 1.75.0 (#120) ([dcf2734](https://github.com/urmzd/saige/commit/dcf27349f91443e5232ffb73e38da36c4d09df31))
- **deps**: bump github.com/anthropics/anthropic-sdk-go (#119) ([67988e5](https://github.com/urmzd/saige/commit/67988e577328506cba3876b3fa40ea5f3623ced8))
- **deps**: bump github.com/openai/openai-go/v3 from 3.76.0 to 3.78.0 (#118) ([6cf52f4](https://github.com/urmzd/saige/commit/6cf52f4ac5ae36acc7d7736cf25a6b52109d357f))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.39.0...v0.40.0)


## 0.38.0 (2026-10-18)

### Breaking

- move the durable backend to anchor (#117) ([827a48b](https://github.com/urmzd/saige/commit/827a48ba78d940077c5ed6c1956b44b6c70e7bac))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.37.0...v0.38.0)


## 0.37.0 (2026-10-16)

### Features

- **eval**: version experiment setups and sample evaluations (#116) ([5a421d1](https://github.com/urmzd/saige/commit/5a421d180c46bafb2af686e32a2fd96b878918fd))

### Misc

- **deps**: bump actions/setup-go from 6 to 7 (#112) ([09bb801](https://github.com/urmzd/saige/commit/09bb80158e3005b27db964e9f566c7cf4ef4a2e0))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.36.0...v0.37.0)


## 0.35.0 (2026-10-11)

### Features

- **definition**: match custom tool arguments in approval rules (#111) ([9f756b4](https://github.com/urmzd/saige/commit/9f756b4c8a4a945d78ff40013ba1b6193be493fc))

### Misc

- **agent**: hold the awaited child until await_subagent runs (#110) ([07f2b5f](https://github.com/urmzd/saige/commit/07f2b5fbfd9b33fe2ad952b47028b97fbbd512fb))
- **deps**: bump actions/checkout from 6 to 7 (#45) ([ba23c00](https://github.com/urmzd/saige/commit/ba23c009bf60ba42cabe8abdf5173dcf600dd86f))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.34.0...v0.35.0)


## 0.34.0 (2026-10-10)

### Breaking

- unified constructors, wrapper.Base, wire-safe errors, deprecated names removed (#106) ([9f23589](https://github.com/urmzd/saige/commit/9f23589503438301f2099586e7df99af243bbe76))
- release follow-ups (citation markers, artifact refs, client locators, modality pricing) (#104) ([efc8c70](https://github.com/urmzd/saige/commit/efc8c70e527f3642bf5c21b198447b8131dfb452))
- **serve,tui**: typed parts in serve, AG-UI, ACP and the TUI (#100) ([de9fb36](https://github.com/urmzd/saige/commit/de9fb3611d5731e90c34cf90ab5b2168e044fd74))
- **persistence**: store node messages and durable records as typed parts (#102) ([00b6639](https://github.com/urmzd/saige/commit/00b6639bae64b0352ec50a25d72dc55e3f4618a4))
- **eval,rag**: typed parts in evals and RAG (#99) ([ebd663b](https://github.com/urmzd/saige/commit/ebd663b8a6006bad5e7cabd8b85e9fb9b592dc77))
- **agent**: modality token estimates, media-safe compaction, tool citations, paused turns, batch conversion (#101) ([3a7b6b8](https://github.com/urmzd/saige/commit/3a7b6b8925c3e346ba16bff88f38ce405b204a9f))
- **privacy,cache**: tokenize parts and media, key the response cache on parts (#98) ([92516f5](https://github.com/urmzd/saige/commit/92516f506deea988db142d27a22f893ea4e2a640))
- **convert**: modality conversion policy, reject by default (#97) ([8a1726a](https://github.com/urmzd/saige/commit/8a1726a4964a27602311f8a4865e38c40a9536c9))
- **catalog**: catalog v2 offerings, endpoints and typed IDs (#92) ([286c725](https://github.com/urmzd/saige/commit/286c725ac58ea3894c892b6c2541f3970efa66ea))
- **google**: map typed parts and stream part deltas natively (#90) ([1276a36](https://github.com/urmzd/saige/commit/1276a36c7f503f12d29d4afcb5b608a2994dfc32))
- **openai**: map typed parts natively on Chat Completions and Responses (#89) ([185926b](https://github.com/urmzd/saige/commit/185926b1025a37783740dd8d3a1e6b89f08d62df))
- **anthropic**: map typed parts natively and stream part deltas (#88) ([9271df2](https://github.com/urmzd/saige/commit/9271df262d06b933c52652a444c7073f0a931f56))
- **ollama**: map typed parts and stream part deltas natively (#87) ([1e9b348](https://github.com/urmzd/saige/commit/1e9b3481de3d15693931216481b0bc9aa0b34011))
- messages are ordered typed parts streamed as part deltas (#86) ([1a7e6dd](https://github.com/urmzd/saige/commit/1a7e6dd053031faf6c6ad8eb4f461187d8f8f075))

### Features

- **cli**: run saige agents in other harnesses (ACP, export, launch, held approvals) (#96) ([65a288a](https://github.com/urmzd/saige/commit/65a288a07134b4e93516467ae108198708c577bc))

### Bug Fixes

- **convert**: move lowered tool result media to a follow-up user message (#108) ([741e2c2](https://github.com/urmzd/saige/commit/741e2c27ee1a0076a42a9035ed2a94f5810e8dbd))
- **google**: send no system instruction for an empty system prompt (#105) ([f25be76](https://github.com/urmzd/saige/commit/f25be760ec1f248a23e6c92de7d986715a836b32))

### Refactoring

- **definition**: build user messages from parts ([6c441cb](https://github.com/urmzd/saige/commit/6c441cb59f263038fd1294d588eddfd7974d80bb))

### Misc

- upgrade guide, message parts guide and current API in every snippet (#107) ([57cc6d8](https://github.com/urmzd/saige/commit/57cc6d83ffbb1eec0040ed2ee12facb1428576e7))
- **mcp**: give the 10 MiB result cases the default call timeout (#95) ([60730f4](https://github.com/urmzd/saige/commit/60730f40e427b9a9e4cbe7bfce952f6453816d8e))
- run CI for pull requests into release branches ([dcf190e](https://github.com/urmzd/saige/commit/dcf190ed8794a56627adaa1117f402a1a8ae0d25))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.33.0...v0.34.0)


## 0.32.0 (2026-10-10)

### Features

- **eval**: inconclusive outcome and saige eval compare regression gate (#85) ([6c29c12](https://github.com/urmzd/saige/commit/6c29c1200e9fdeac4600fb0d3aff29d4931971c6))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.31.1...v0.32.0)


## 0.31.1 (2026-10-10)

### Bug Fixes

- **rag**: safe filesystem source defaults (#83) ([063dcca](https://github.com/urmzd/saige/commit/063dccae148836893c822895dfaa2aea5b64ecca))

### Misc

- **release**: read the sr-releaser key from the release environment (#84) ([e2dae64](https://github.com/urmzd/saige/commit/e2dae64b517156a053ff7511c0925b88ed18ac87))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.31.0...v0.31.1)


## 0.31.0 (2026-10-10)

### Features

- **batch**: vendor batch APIs behind types.BatchProvider with durable jobs (#82) ([1d6c7f3](https://github.com/urmzd/saige/commit/1d6c7f3abf314e746ff097d4335b9f25dfcaebd7))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.30.0...v0.31.0)


## 0.24.0 (2026-10-09)

### Features

- **agent**: typed function tools and adaptive approval grants (#68) ([0521163](https://github.com/urmzd/saige/commit/052116359d93774f9dd7036f92ff3671982cbc18))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.23.0...v0.24.0)


## 0.22.0 (2026-10-09)

### Breaking

- harden agent runtime, add a JSON model catalog, and run on a single Postgres 18 (#64) ([cc59a32](https://github.com/urmzd/saige/commit/cc59a325c6f62679a2fb5bdfe2b159884321d1d3))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.21.1...v0.22.0)


## 0.21.1 (2026-09-20)

### Bug Fixes

- **lint**: use reflect.Pointer and drop unused root assignment (#63) ([5af1fb6](https://github.com/urmzd/saige/commit/5af1fb662d3fdc0e43e5661be5af66661b34ed95))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.21.0...v0.21.1)


## 0.21.0 (2026-09-20)

### Features

- add local durable approvals and atomic budget admission (#62) ([9d39891](https://github.com/urmzd/saige/commit/9d398917931b29d57b1ff124a4b65582429cd43c))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.20.0...v0.21.0)


## 0.20.0 (2026-09-20)

### Breaking

- **rag**: move knowledge graph under rag as a retrieval backend (#61) ([d2a04cf](https://github.com/urmzd/saige/commit/d2a04cfc1c28762e117f9b4c2f005003501fa78e))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.19.0...v0.20.0)


## 0.19.0 (2026-09-20)

### Features

- validate model controls and isolate catalog snapshots (#60) ([b0790a3](https://github.com/urmzd/saige/commit/b0790a363f65a31279bc1ce2b7f418705c54c083))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.18.0...v0.19.0)


## 0.18.0 (2026-09-20)

### Features

- add isolated orchestration and provider cache policies (#59) ([1d1a557](https://github.com/urmzd/saige/commit/1d1a55775ae23b8076157a9bb2fb596cd699235a))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.17.0...v0.18.0)


## 0.17.0 (2026-09-20)

### Features

- **tree**: print conversation documents with run metadata (#58) ([3b9e89c](https://github.com/urmzd/saige/commit/3b9e89c9ee5d2770c1f545621b2aef71c90de644))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.16.2...v0.17.0)


## 0.16.2 (2026-09-19)

### Bug Fixes

- **schema**: preserve nullable tool properties across providers (#57) ([9ebceb1](https://github.com/urmzd/saige/commit/9ebceb172a9b7b03a7dee73b9e758c55973a13d8))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.16.1...v0.16.2)


## 0.16.1 (2026-09-19)

### Bug Fixes

- **openai**: send structured-output schemas that strict mode accepts (#56) ([9468f0c](https://github.com/urmzd/saige/commit/9468f0cebfd8df57bea97656a28886a3ca34d0ef))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.16.0...v0.16.1)


## 0.16.0 (2026-09-19)

### Features

- **eval**: add a Sampler to measure how stable scores and subjects are (#55) ([9d396ca](https://github.com/urmzd/saige/commit/9d396ca825ed2949453a5808d95bb6cbaf34d5fa))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.15.0...v0.16.0)


## 0.15.0 (2026-09-19)

### Features

- **agent**: run tools sequentially in request order when capped at one (#54) ([1c13029](https://github.com/urmzd/saige/commit/1c13029d8a103319bfa405dd576c42c2d99a5160))
- model capability category, model registry with pricing, budgets, MCP client and tool gating (#53) ([a9c129a](https://github.com/urmzd/saige/commit/a9c129a883112ca957f27f15ed9ace887b092535))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.14.0...v0.15.0)


## 0.14.0 (2026-07-25)

### Features

- **ollama**: expose chat generation options and thinking control (#52) ([3e45ae5](https://github.com/urmzd/saige/commit/3e45ae568e25bedd60af52934d4b62566e7b061f))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.13.1...v0.14.0)


## 0.13.1 (2026-07-17)

### Bug Fixes

- **release**: attach binaries when cutting the release ([7867d6a](https://github.com/urmzd/saige/commit/7867d6a232c3117954d04f97a7f70732a1e817c3))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.13.0...v0.13.1)


## 0.13.0 (2026-07-17)

### Features

- **eval**: add generic live-eval harness and saige eval CLI (#51) ([f855df0](https://github.com/urmzd/saige/commit/f855df0ee2faf3b093de4cc50a03c36125bf4759))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.12.4...v0.13.0)


## 0.12.4 (2026-07-15)

### Bug Fixes

- **rag**: harden recursive chunker bounds (#50) ([a04d984](https://github.com/urmzd/saige/commit/a04d9840705058a4084c173c750274e8cffd4328))

### Misc

- restructure READMEs into per-package entrypoints (#49) ([125f4c9](https://github.com/urmzd/saige/commit/125f4c9cae9ab9df7d712bc2c96e35fa7090048f))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.12.3...v0.12.4)


## 0.12.3 (2026-07-12)

### Bug Fixes

- **agent**: assistant-attributed compaction summaries + hardened failure paths (#48) ([820bc8a](https://github.com/urmzd/saige/commit/820bc8a3b5f2b923b298853fcde917b060564bd6))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.12.2...v0.12.3)


## 0.12.2 (2026-07-11)

### Bug Fixes

- resolve 18 correctness, durability, and honesty gaps (#47) ([63cc20b](https://github.com/urmzd/saige/commit/63cc20b9ff1d60849a715ebc0d98e0dc3bdf852a))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.12.1...v0.12.2)


## 0.12.1 (2026-06-26)

### Bug Fixes

- **deps**: bump Go to 1.25.11 to clear stdlib vulns (#46) ([8c27bbf](https://github.com/urmzd/saige/commit/8c27bbfe34fe13c05301f68d1133da6cf205bab2))

### Misc

- bump GitHub Actions to Node 24 majors and switch app token to client-id ([d44ab97](https://github.com/urmzd/saige/commit/d44ab972812c251df8371981ab0430cf95da0b55))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.12.0...v0.12.1)


## 0.12.0 (2026-05-31)

### Features

- **agent**: durable workflows, handoffs, response caching, multimodal tool output (#38) ([6813d99](https://github.com/urmzd/saige/commit/6813d996899e8211a4642c199292aeade4faedaa))

### Misc

- **ci**: bump sr to v8 ([63d8d95](https://github.com/urmzd/saige/commit/63d8d95a5c62b856d5a225f49622a303aafad814))
- **ci**: remove unused force input from release workflow ([49bd335](https://github.com/urmzd/saige/commit/49bd335124cc04ed82ec5c131e7318d0367e80da))
- **community**: add GitHub community-health files ([7d9ef30](https://github.com/urmzd/saige/commit/7d9ef30991e7f0d536a4d3ac89bd748fc502e7ba))
- **fix**: standardize README format ([559bf00](https://github.com/urmzd/saige/commit/559bf0047352973a92c0bc9b1b2b884349e54315))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.11.2...v0.12.0)


## 0.11.2 (2026-04-19)

### Bug Fixes

- **ci**: drop removed sr action force input ([178da89](https://github.com/urmzd/saige/commit/178da896b36ea86ed1eff9ff6cb85792ecfb4f7e))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.11.1...v0.11.2)


## 0.11.1 (2026-04-16)

### Bug Fixes

- **ci**: migrate sr v4 to v7 for artifact and input support (#30) ([6157a0e](https://github.com/urmzd/saige/commit/6157a0e78f6dd84b321bf89aad55014643a54be9))

### Misc

- migrate sr config and action to v4 ([a42affe](https://github.com/urmzd/saige/commit/a42affe909f327dcbd5258f631f1b87f48351d0c))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.11.0...v0.11.1)


## 0.11.0 (2026-04-12)

### Features

- **provider**: implement ModelProvider across all adapters ([d67c946](https://github.com/urmzd/saige/commit/d67c94650b68e9cba9124b77db1ebd7bd4cdf8f9))
- **types**: add ModelProvider interface and response metadata ([a10780b](https://github.com/urmzd/saige/commit/a10780baeb99a241612a3be422b2d349af8e9f22))

### Refactoring

- **agent**: update metric calls to pass operation names ([f1335e6](https://github.com/urmzd/saige/commit/f1335e69d9c3f41a67baa721b1fd67077745fc58))
- **otel**: implement OpenTelemetry GenAI semantic conventions ([110b5a5](https://github.com/urmzd/saige/commit/110b5a5e0a6662fbe62ad74d6fff505e37af4c3f))

### Miscellaneous

- **types**: update metrics tests for interface changes ([a69309f](https://github.com/urmzd/saige/commit/a69309fc223f011b135d4a3ccf40d4b941fb8aa2))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.10.0...v0.11.0)


## 0.10.0 (2026-04-10)

### Features

- **cli**: migrate to Cobra; add update and version subcommands ([8231b4c](https://github.com/urmzd/saige/commit/8231b4c0141b23a82e62e8095e40e7c42a3a2e83))

### Bug Fixes

- resolve golangci-lint errors in update.go and rag.go ([e40d728](https://github.com/urmzd/saige/commit/e40d728ae372c3a7faf29fecd09a45af287d17a0))
- add missing update.go and fix gitignore matching cmd/saige/ ([fbf3f56](https://github.com/urmzd/saige/commit/fbf3f56482e7e2682408598a346f8daaca381e72))

### Refactoring

- **cmd**: consolidate output format flag to global --format ([cfe16d8](https://github.com/urmzd/saige/commit/cfe16d8b66d8653b81238ed78714800d45d7273b))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.9.0...v0.10.0)


## 0.9.0 (2026-04-09)

### Features

- absorb zoro research tools and add MCP server ([e0a3474](https://github.com/urmzd/saige/commit/e0a347443b003b95cfce5bd3a718df70fc891e98))

### Bug Fixes

- **ci**: suppress gosec G304 on intentional file tools, bump Go to 1.25.9 ([b9f0292](https://github.com/urmzd/saige/commit/b9f0292159ef69e448bc2c3bf476ff33a12b42e1))

### Documentation

- add research tools, SearXNG client, graph formatting, and MCP server ([872a33f](https://github.com/urmzd/saige/commit/872a33feeb1eeb90aead8a2748df9ecf6aef1752))

### Miscellaneous

- **gitignore**: ignore .fastembed_cache ([d60dc69](https://github.com/urmzd/saige/commit/d60dc69eb3dcef3213bebadc0aad835dafc3cecd))
- add linguist overrides to fix language stats (#25) ([39066cf](https://github.com/urmzd/saige/commit/39066cf684dd3b11e1a0c3333793f43741ce3a78))
- **deps**: bump github.com/anthropics/anthropic-sdk-go ([5dcdf7c](https://github.com/urmzd/saige/commit/5dcdf7c9ea3aadf96ca465a035d1bdd21792f238))
- **deps**: bump github.com/openai/openai-go/v3 from 3.29.0 to 3.30.0 ([a513c57](https://github.com/urmzd/saige/commit/a513c57e81a2f7404f88d3c41ecfc67ab1e1703e))
- **deps**: bump actions/setup-go from 5 to 6 ([ce416d1](https://github.com/urmzd/saige/commit/ce416d1db81baeb0eea46c755b660ce377261acf))
- **deps**: bump actions/create-github-app-token from 1 to 3 ([f17d9da](https://github.com/urmzd/saige/commit/f17d9dae6a23a7e4be404d133e4a137aeaa73a93))
- **deps**: bump golangci/golangci-lint-action from 6 to 9 ([e7c4e02](https://github.com/urmzd/saige/commit/e7c4e02d72d0d201eb05ce801cf081723655504d))
- **deps**: bump actions/upload-artifact from 4 to 7 ([e35b2f1](https://github.com/urmzd/saige/commit/e35b2f1016620ae365943356e1aac899e56843d8))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.8.0...v0.9.0)


## 0.8.0 (2026-04-05)

### Features

- add persistence, extended thinking, and observability (#22) ([69067fa](https://github.com/urmzd/saige/commit/69067fa4c2f247b8389f5864af9c3ed209fc5778))
- **eval**: add universal evaluation framework (#21) ([9e18876](https://github.com/urmzd/saige/commit/9e1887652313bb1c7f48ef6100d1d81d2cdbb2ba))

### Miscellaneous

- remove arxiv binary and ignore build artifacts ([29f7794](https://github.com/urmzd/saige/commit/29f7794baf6f5e6bc65319e486a8cc36c69fb565))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.7.0...v0.8.0)


## 0.7.0 (2026-03-30)

### Features

- **ollama**: add thinking support to generation ([46f8124](https://github.com/urmzd/saige/commit/46f81247a95dc3c7ad32690d75af1ceb90abe808))

### Bug Fixes

- **agent**: reduce runLoop complexity and add compaction tests ([2523714](https://github.com/urmzd/saige/commit/2523714cae68481183e648cacd65c44c1c9ee377))
- **agent**: redesign compaction to use tree branching and fix related bugs ([36a9799](https://github.com/urmzd/saige/commit/36a979959a81f2467fe8fcb6e2040d1368662646))

### Miscellaneous

- update sr action from v2 to v3 ([b9f698a](https://github.com/urmzd/saige/commit/b9f698a3c38d4251231f6bfb50a61e1d2f0ecafb))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.6.1...v0.7.0)


## 0.6.1 (2026-03-29)

### Bug Fixes

- **release**: add patch bump for refactor commit type ([7c33ba0](https://github.com/urmzd/saige/commit/7c33ba06b695fe6fe6d2c2d11a002ee8ba54192f))

### Miscellaneous

- **deps**: bump actions/checkout from 4 to 6 ([15902ab](https://github.com/urmzd/saige/commit/15902ab56021e6ef2e1068ae1f6c27b163d370b4))
- **deps**: bump golang.org/x/net from 0.41.0 to 0.52.0 ([00e495b](https://github.com/urmzd/saige/commit/00e495bb1fdfd9a600230d2b9241a763514d1823))
- **deps**: bump github.com/openai/openai-go/v3 from 3.27.0 to 3.29.0 ([bbabe89](https://github.com/urmzd/saige/commit/bbabe897056d1539a529055bd787f221fc9a7cba))
- **deps**: bump github.com/anthropics/anthropic-sdk-go ([66ed8cf](https://github.com/urmzd/saige/commit/66ed8cfec35fc5bfd6aa93595410f16ef690cdc5))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.6.0...v0.6.1)


## 0.6.0 (2026-03-29)

### Features

- **tui**: add unified Output interface and template system ([0e0f02a](https://github.com/urmzd/saige/commit/0e0f02aa022bdff50b418f54f94f1c1b43629cf9))

### Bug Fixes

- **tui**: reduce cyclomatic complexity in stream rendering ([6a8c351](https://github.com/urmzd/saige/commit/6a8c351e4fa19f14149aac0248a80a51a35e05b6))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.5.0...v0.6.0)


## 0.5.0 (2026-03-29)

### Breaking Changes

- **rag**: extract context assembler to dedicated package ([0ba981c](https://github.com/urmzd/saige/commit/0ba981c0ccb915fb8602129f9003a82314f2b83f))
- **tree**: propagate context through tree operations ([d0ae090](https://github.com/urmzd/saige/commit/d0ae090f3b9397687d33c6640667347aa7050b69))

### Features

- **provider**: handle structured tool errors across adapters ([f878467](https://github.com/urmzd/saige/commit/f878467849967c71ab06a2bddef085a74babd0a7))
- **agent**: add functional options pattern ([686db0e](https://github.com/urmzd/saige/commit/686db0ebf317af6f70ade4149c3312b50cc09975))
- **types**: add IsError flag to tool results ([a0df939](https://github.com/urmzd/saige/commit/a0df939d1ccdfd212fad1c349a045946e2d69f01))

### Documentation

- update README with new features and examples ([a6e641c](https://github.com/urmzd/saige/commit/a6e641cc8c0e73f364fdab28378286964aa4b770))

### Miscellaneous

- **agent**: update for context propagation and error handling ([18729b7](https://github.com/urmzd/saige/commit/18729b7e910533ab2b7a09092505db44268bd503))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.4.1...v0.5.0)


## 0.4.1 (2026-03-28)

### Bug Fixes

- resolve all golangci-lint errors for v2 compatibility ([e1e3000](https://github.com/urmzd/saige/commit/e1e30003f7265b0bfb900821edc774e5564a6772))
- **deps**: bump Go to 1.25.8 and x/net to v0.45.0 ([baf9596](https://github.com/urmzd/saige/commit/baf95965531fa7d56821c2bfc577a81c75b99f9e))
- **ci**: upgrade golangci-lint to v2 for Go 1.25 compatibility ([3e1560c](https://github.com/urmzd/saige/commit/3e1560cdfc73aabce6a4f643ad6c681e778f3929))

### Documentation

- update README ([d5bd6e8](https://github.com/urmzd/saige/commit/d5bd6e86b697290afcee1a461814841eaa770496))
- **skills**: align SKILL.md with agentskills.io spec ([465d111](https://github.com/urmzd/saige/commit/465d1117f4049d5411155efe6dc68040fd08a932))
- remove architecture diagram, fix project name ([6df379e](https://github.com/urmzd/saige/commit/6df379edbb580ea404610a8f6bbb5dbe5019988d))

### Miscellaneous

- use sr-releaser GitHub App for release workflow (#11) ([f4d3a7d](https://github.com/urmzd/saige/commit/f4d3a7dc4efc4d9dfbd49fd172012e13680066d5))
- update semantic-release action to sr@v2 ([0753bcf](https://github.com/urmzd/saige/commit/0753bcfc5a94ecc5c42043ea21549a47ca2cea12))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.4.0...v0.4.1)


## 0.3.1 (2026-03-22)

### Bug Fixes

- **examples**: update default ollama model to qwen3.5:4b ([310170d](https://github.com/urmzd/saige/commit/310170d6d612d8cd0fe2f173a5377415de4d3282))

### Miscellaneous

- **teasr**: configure output formats and font settings ([ae7b1f3](https://github.com/urmzd/saige/commit/ae7b1f3b5ae75d1ef0d68670659c8f5c262d621d))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.3.0...v0.3.1)


## 0.3.0 (2026-03-22)

### Features

- **rag**: add parallelism, tokenizer, extractors, sources, and caching ([2b2bc72](https://github.com/urmzd/saige/commit/2b2bc727bd9478e34898da0c0bc4ba8b626366cb))

### Documentation

- add showcase screenshot ([fdf3e88](https://github.com/urmzd/saige/commit/fdf3e88023dbb5ea7f2c1a183227cd2e403c3c0e))
- add RLHF feedback to README, AGENTS.md, llms.txt, and skill ([7d492b3](https://github.com/urmzd/saige/commit/7d492b3ff265cb89ef9ef55e095185225a4ced86))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.2.1...v0.3.0)


## 0.2.1 (2026-03-19)

### Bug Fixes

- **agent**: redesign feedback as permanent leaf nodes off target ([d2317dd](https://github.com/urmzd/saige/commit/d2317dd18f368d04b1c20332922cc157a3848508))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.2.0...v0.2.1)


## 0.2.0 (2026-03-19)

### Features

- **agent**: add RLHF feedback events for conversation rating ([28bb7ef](https://github.com/urmzd/saige/commit/28bb7ef44e8c12c9d070131fe3cb0bafb12b73bb))

[Full Changelog](https://github.com/urmzd/saige/compare/v0.1.0...v0.2.0)


## 0.1.0 (2026-03-19)

### Features

- unify adk, kgdk, and ragdk into saige ([f45815c](https://github.com/urmzd/saige/commit/f45815c69624504b4bd5b0280bb72f99e1375ffa))
