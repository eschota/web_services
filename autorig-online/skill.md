# AutoRig.online Agent Skill

AutoRig.online rigs and animates 3D models: a humanoid, an animal, a creature or a car. You upload a file and get a
rigged, animated model in a browser viewer, with downloads for Unity, Unreal Engine and Blender.

**Upload is free and needs no account, no API key and no registration.** An API key is needed only to download the
files, and it is the key of the person's own AutoRig account.

## Quick start

```
# 1. Upload (no auth). Answer: task_id, viewer_url, status_url, owner_token, claim_url
curl -F "file=@model.glb" https://autorig.online/api/agent/tasks

# 2. Wait until "state" is "ready" (a few minutes; longer when the service is busy)
curl "https://autorig.online/api/agent/tasks/TASK_ID?wait=60"

# 3. Download with the API key of the person's account
curl -L -H "Authorization: Bearer $AUTORIG_API_KEY" -H "X-Owner-Token: OWNER_TOKEN" \
     -o rigged.glb https://autorig.online/api/agent/tasks/TASK_ID/download/glb
```

## Upload: `POST /api/agent/tasks`

| How | Request |
| --- | --- |
| A local file | `curl -F "file=@model.glb" https://autorig.online/api/agent/tasks` |
| A public link | `curl -H "Content-Type: application/json" -d '{"url":"https://example.com/model.glb"}' https://autorig.online/api/agent/tasks` |
| Raw body | `curl --data-binary @model.glb "https://autorig.online/api/agent/tasks?filename=model.glb"` |

- Inputs: GLB, FBX, OBJ, or a ZIP with the model and its textures, up to 512 MB (models up to 5 million triangles).
  A picture (PNG, JPG, WEBP) starts the picture to 3D model to rig conveyor.
- One model per task: a single character, creature or vehicle.
- The link must be a direct public download (no login page, no HTML).
- Upload from a shell or an HTTP client. A browser file dialog driven by an automation tool caps the file size
  (often at 10 MB) and is the wrong tool.
- Optional `Authorization: Bearer <key>`: the task then belongs to that account from the start.

Answer, HTTP 201:

```json
{
  "task_id": "…",
  "state": "processing",
  "viewer_url": "https://autorig.online/task?id=…",
  "status_url": "https://autorig.online/api/agent/tasks/…",
  "download_url": "https://autorig.online/api/agent/tasks/…/download/glb",
  "owner_token": "…",
  "owner": "anonymous",
  "claim_url": "https://autorig.online/api/agent/claim?task=…&token=…",
  "next": "what to do next, in plain words"
}
```

Keep `owner_token`. It proves the anonymous task is yours.

## Status: `GET /api/agent/tasks/{task_id}`

- `?wait=60` blocks up to that many seconds (maximum 120) until the rig is ready.
- `state`: `processing`, `ready` or `failed`. Rigging takes a few minutes, and up to about 15 when the service is
  busy. `progress_percent` stays at 0 while the task waits its turn; `elapsed_seconds` shows how long it has taken.
  After 30 minutes without a result, give the person `viewer_url` and stop polling.
- When ready: `category` (humanoid, quadruped, …), `animations` (clip names), `formats` (download links) and
  `download` (`allowed`, `reason`, `how`).
- `viewer_url` is public and works from the start (it shows the live progress). When the task is ready, the rigged,
  animated model plays there for free; give this link to the person.

## Download: `GET /api/agent/tasks/{task_id}/download/{format}`

- Formats: `glb` (the model with all animations), `fbx` (Unity, Unreal Engine, Blender; `unity` and `unreal` are
  aliases), `zip` (everything), `clip-<index>.glb` and `clip-<index>.fbx` (one clip; the index is the position in
  `animations`, from 0).
- Send `Authorization: Bearer <key>`. The answer is a redirect to the file, so use `curl -L`.
- FBX and ZIP are built on request. The call waits for them; an HTTP 202 answer means "repeat this request".
- The key: the person signs in with Google at https://autorig.online/developers and presses "Generate API Key".
  Ask the person for the key. Do not create an account or a key for them.
- A task uploaded without a key: add `X-Owner-Token: <owner_token>`. The task moves into the key's account, then the
  download starts. `POST /api/agent/tasks/{task_id}/claim` does only the move.
- Downloading needs an active plan on the account: unlimited monthly, or a 5-task pack
  (https://autorig.online/buy-credits).
- A person without an agent: open `claim_url` in a browser, sign in, download on the task page.

| HTTP | `error.code` | Meaning |
| --- | --- | --- |
| 401 | `api_key_required` | No key was sent. Ask the person for their key. |
| 401 | `account_api_key_required` | The key is invalid, or is not a key of a signed-in account. |
| 402 | `download_subscription_required` | The account has no active plan. |
| 403 | `download_not_owner` | The task belongs to someone else, or `X-Owner-Token` is missing. |
| 409 | `not_ready` | The rig is still being built. Poll the status. |

## Errors and limits

- Every error is JSON: `{"error": {"code": "…", "message": "…", "docs": "https://autorig.online/llms.txt"}}`.
  The message says what to change.
- HTTP 429 and 503 carry `Retry-After`. Wait that long and repeat the same request.
- Task creation is rate limited per address. Upload one model at a time.

## MCP server

- URL: `https://autorig.online/mcp` (Streamable HTTP, stateless, no authentication).
- Tools: `rig_model_from_url`, `how_to_upload_local_file`, `get_task`, `get_download`.
- A remote MCP server cannot read your local disk. For a local file, call `how_to_upload_local_file` and run the
  command it returns, then use `get_task`.
- To download, pass `api_key` to `get_download`, or send `Authorization: Bearer <key>` on the MCP connection.
- Claude Code: `claude mcp add --transport http autorig https://autorig.online/mcp`

## Machine-readable descriptions

- Guide: https://autorig.online/api/agent (Markdown), https://autorig.online/llms.txt
- OpenAPI 3.1: https://autorig.online/api/agent/openapi.json
- MCP server card: https://autorig.online/.well-known/mcp/server-card.json
- API catalog (RFC 9727): https://autorig.online/.well-known/api-catalog

## What the conveyor does

- **Any input.** A 3D model (GLB, FBX, OBJ, ZIP with textures), a picture, or a picture of a car. One task is one
  viewer page.
- **Rig and animation.** The skeleton and skin are built from the geometry, animation clips are retargeted at once,
  and quality checks (joint placement, skin tears, limb collisions) run in the background.
- **Categories**, each with its own skeleton template, skin rules and clip library: biped / humanoid, quadruped
  (dogs, cats, bears, cows, pigs), equine (horses, deer, zebras), bird, serpent, monster, multilimb, hands, primate,
  vehicle (cars).
- **Textures.** A model's own textures are kept. A model without textures gets PBR textures automatically.
- **Languages.** English, Russian (`/ru/`), Chinese (`/zh/`), Hindi (`/hi/`), Persian (`/fa/`).

## Pages for people

- Home and upload: https://autorig.online/
- How it works: https://autorig.online/how-it-works
- FAQ: https://autorig.online/faq
- Gallery: https://autorig.online/gallery
- Developer page and API keys: https://autorig.online/developers
- Plans: https://autorig.online/buy-credits
- Blender plugin: https://autorig.online/blender-plugin
- A task page: `https://autorig.online/task?id={task_id}`
