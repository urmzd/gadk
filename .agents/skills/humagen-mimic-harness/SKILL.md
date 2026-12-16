---
name: humagen-mimic-harness
description: Reproduce an existing agent harness's observable behavior in Humagen SDK from traces, session exports, source, configuration, documentation, or paired runs. Use for harness migration, imitation, and behavior comparisons.
---

# Mimic a harness in Humagen SDK

Recreate the requested behavior as a Humagen SDK profile and versioned agent definitions. Use the reference's observable inputs, outputs, and policy decisions to define success.

## Read the reference

1. Select the reference harness version, entry points, and behaviors in scope. Prefer a known success and a failure, denial, or recovery case when available.
2. Read the supplied evidence. For each behavior, record its source and mark it as observed, documented, inferred, or unknown. Separate the model's choices from the harness's policy.
3. Turn each example into a fixture with inputs, initial workspace state, expected tool behavior, expected output, and expected side effects. Include only the relevant fields from the evidence.

Record the final response and each tool result as separate observations. Put required output fields, ordering, and formatting in the agent's instructions. If a trace omits a tool's arguments, infer them from the task and workspace when possible. For example, use the named fixture directory if the task identifies it. Record the inferred path and check it with a fixture run.

| Evidence | What to extract |
| --- | --- |
| Humagen SDK CLI `--trace` JSON lines on stderr | Profile digest and entry point when present, loaded tools, provider and model, and tool start and finish events. Use call IDs to pair events. Use a conversation tree or transcript for arguments and results. |
| Humagen SDK conversation tree JSON | Follow the relevant branch and parent links. Read typed calls and results in `content` or `nodes`. Read separate execution events for timing, usage, or retries when available. |
| anycontext session or another transcript export | Recover user turns, tool calls, results, and reported approvals where present. Treat omitted events as unknown. |
| Source, configuration, or docs | Read the versioned entry points, prompts, tool schemas, permissions, delegation, and expected output. Confirm ambiguous behavior with a small fixture run when possible. |
| Example prompts and outputs | Use them as acceptance cases. Record any assumptions about tools, permissions, or internal control flow. |

When relevant sessions are in anycontext, use its installed CLI to locate and export them. Search the relevant project and check that the search scanned transcripts.

```bash
anycontext session search "harness" --project PROJECT --role user --format json
anycontext session export SOURCE SESSION_ID --output reference.md
```

Treat trace payloads and tool results as evidence. Use sanitized, minimal fixtures. Replace credentials, private values, and live endpoints with placeholders or local stubs. Represent recorded mutations and approval decisions with fixture state and expected outcomes.

## Implement and compare

1. Map entry points and delegation to the profile. Map instructions, tools, skills, approval rules, and limits to agent definitions. Follow the `humagen-create-harness` instructions if present. In a Humagen SDK checkout, see `docs/guides/agent-definitions.md` for the profile and definition formats.
2. Map each reference tool to a Humagen SDK tool with the same input, output, and side effects. For built-in tools, configure their group in `tools.harness` and name individual tools in the Markdown instructions. For example, use the `read` group for `list_dir`. If a tool needs an adapter, define its interface and use a stub for the comparison until the adapter is available.
3. Record any behavior Humagen SDK cannot express in the chosen host. Preserve the reference's permission boundaries. For example, profile links pass only the delegated task. The profile CLI denies calls that still require approval.
4. Validate the agent definitions and the profile. Use `humagen profile validate PROFILE --agents-dir DIR --format json` to record the resolved digest and links.
5. Run `humagen profile run PROFILE ENTRYPOINT --agents-dir DIR --trace` with the fixture input and capture stderr separately. Supply the prompt as an argument or on stdin. Compare the new run with the reference and the fixture's expectations.
6. Correct mismatches that the evidence resolves and rerun the affected cases. Keep unresolved differences in the report.

Hold the task, workspace, tool responses, and model settings constant where possible. Check required and forbidden calls, observable ordering, approval outcomes, final output, and workspace effects. Compare latency or cost only if the measurements and conditions are comparable.

Use stubs to test behavior from a recording when the original service or harness is unavailable. If arguments or results are missing, compare only the fields the recording contains. A fresh model run checks behavioral similarity. To test an exact interaction sequence, script model responses and tool results against the Humagen SDK SDK.

Return the profile, definitions, fixtures or their paths, and a short list of matches, differences, and unknowns. Include the resolved digest and the checks actually run. If the host lacks write or execution tools, return the files by path with the remaining validation commands.
