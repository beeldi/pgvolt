// Mirrors the open issues of an upstream repository into this one, so a fix in
// this fork has an issue to track and close. Run by
// .github/workflows/mirror_upstream_issues.yml through actions/github-script.
//
// A mirror carries a hidden marker naming its source, so a later run finds it
// whatever its labels or state, and never mirrors an issue twice. The copied
// text must not notify upstream people or add a "mentioned this" entry to an
// upstream issue: mentions are broken, references point through
// redirect.github.com, and GitHub's own renderer checks each body before it is
// posted.

export const MIRROR_LABEL = `upstream`
export const UPSTREAM_CLOSED_LABEL = `upstream: closed`

const LABELS = {
  [MIRROR_LABEL]: {
    color: `c5def5`,
    description: `Mirrored from an upstream Electric issue`,
  },
  [UPSTREAM_CLOSED_LABEL]: {
    color: `d4c5f9`,
    description: `Closed or moved upstream: check before fixing`,
  },
}

// An issue body holds at most 65536 characters; keep room for the header.
const MAX_ISSUE_BODY = 65536
const MAX_BODY_TEXT = 60000

// Each create costs a render or two and a write: 100 stays well inside the
// hourly budgets of GITHUB_TOKEN and GitHub's content-creation limit.
export const MAX_CREATE_PER_RUN = 100
// Label changes beyond this wait for the next run.
export const MAX_LABEL_WRITES_PER_RUN = 100

// Only issues this workflow opened count as mirrors, so an issue anyone opens
// with a copied marker cannot stop an upstream issue from being mirrored.
export const MIRROR_AUTHOR = `github-actions[bot]`

// A mirror's description starts with its marker; a marker quoted further
// down, by anyone, names no mirror.
const MARKER_RE = /^<!-- upstream-issue: ([\w.-]+\/[\w.-]+)#(\d+) -->/

export function marker(repo, number) {
  return `<!-- upstream-issue: ${repo}#${number} -->`
}

export function parseMarker(body) {
  const match = MARKER_RE.exec(body ?? ``)
  return match ? { repo: match[1], number: Number(match[2]) } : null
}

export function upstreamUrl(repo, number) {
  return `https://redirect.github.com/${repo}/issues/${number}`
}

const FENCE_RE = /^[ \t]*((?:>[ \t]*)*)(`{3,}|~{3,})/
const QUOTED_RE = /^[ \t]*>/
const LIST_ITEM_RE = /^ {0,3}([-*+]|\d+[.)])\s/
const INDENTED_RE = /^( {4}|\t)/
const PARAGRAPH_BREAK_RE = /(\n[ \t]*\n)/
const INLINE_CODE_RE = /(`+)(?!`)[\s\S]*?[^`]\1(?!`)/g

// Splits markdown into prose and code, where code is what GitHub renders
// without links or mentions: fenced blocks, indented blocks and code spans.
// A fence left open is treated as prose, so a misread can only over-escape.
export function splitCode(markdown) {
  const segments = []
  const push = (code, text) => {
    if (!text) return
    const last = segments[segments.length - 1]
    if (last && last.code === code) last.text += text
    else segments.push({ code, text })
  }

  let prose = ``
  const flushProse = () => {
    for (const paragraph of prose.split(PARAGRAPH_BREAK_RE)) {
      let last = 0
      for (const match of paragraph.matchAll(INLINE_CODE_RE)) {
        push(false, paragraph.slice(last, match.index))
        push(true, match[0])
        last = match.index + match[0].length
      }
      push(false, paragraph.slice(last))
    }
    prose = ``
  }

  let fence = null
  let previousBlank = true
  let inIndentedCode = false
  let inList = false

  for (const line of markdown.split(/(?<=\n)/)) {
    const content = line.replace(/\r?\n$/, ``)
    if (fence) {
      // A fence inside a block quote ends with the quote.
      if (!fence.quoted || QUOTED_RE.test(content)) {
        fence.text += line
        const close = FENCE_RE.exec(content)
        if (
          close &&
          close[2][0] === fence.marker[0] &&
          close[2].length >= fence.marker.length &&
          content.slice(close[0].length).trim() === ``
        ) {
          push(true, fence.text)
          fence = null
        }
        continue
      }
      push(true, fence.text)
      fence = null
    }
    const open = FENCE_RE.exec(content)
    if (open) {
      flushProse()
      fence = { marker: open[2], quoted: open[1] !== ``, text: line }
      previousBlank = false
      inIndentedCode = false
      continue
    }
    const blank = content.trim() === ``
    if (
      !blank &&
      INDENTED_RE.test(content) &&
      !inList &&
      (previousBlank || inIndentedCode)
    ) {
      flushProse()
      push(true, line)
      inIndentedCode = true
      previousBlank = false
      continue
    }
    if (blank && inIndentedCode) {
      push(true, line)
      previousBlank = true
      continue
    }
    if (!blank) {
      inIndentedCode = false
      if (LIST_ITEM_RE.test(content)) inList = true
      else if (previousBlank && !INDENTED_RE.test(content)) inList = false
    }
    prose += line
    previousBlank = blank
  }
  if (fence) prose += fence.text
  flushProse()
  return segments
}

// One left-to-right pass over prose, so a URL is consumed before the issue
// references and mentions it may contain.
const PROSE_TOKEN_RE =
  /(https?:\/\/[^\s<>"'`\])]+)|(?<![\w./@-])([A-Za-z0-9][\w.-]*\/[\w.-]+)#(\d+)\b|(?<![\w&#/])(?:#|GH-)(\d+)\b|(?<![\w`@/])@(?=[A-Za-z0-9])/g

const GITHUB_REFERENCE_URL_RE =
  /^https?:\/\/(?:www\.)?github\.com\/([\w.-]+\/[\w.-]+\/(?:issues|pull|pulls|discussions)\/\d+)/i

// A zero-width space after the @ keeps the text and drops the mention.
const BROKEN_AT = `@\u200b`

function rewriteProse(text, upstream) {
  return text.replace(
    PROSE_TOKEN_RE,
    (_match, url, crossRepo, crossNumber, number) => {
      if (url) {
        return url.replace(
          GITHUB_REFERENCE_URL_RE,
          (_whole, path) => `https://redirect.github.com/${path}`
        )
      }
      if (crossRepo) {
        return `[${crossRepo}#${crossNumber}](${upstreamUrl(crossRepo, crossNumber)})`
      }
      if (number) {
        return `[${upstream}#${number}](${upstreamUrl(upstream, number)})`
      }
      return BROKEN_AT
    }
  )
}

// Rewrites an upstream issue body for this repository: `#12` points at the
// upstream issue instead of this repository's #12, references go through
// redirect.github.com, and mentions notify no one. Code is left as written.
export function rewriteMarkdown(markdown, upstream) {
  return splitCode(markdown)
    .map((segment) =>
      segment.code ? segment.text : rewriteProse(segment.text, upstream)
    )
    .join(``)
}

// What GitHub renders for a mention or for an issue, pull request or
// discussion reference: each notifies someone or lands in a timeline.
const NOTIFYING_HTML_RE =
  /class="[^"]*\b(?:user-mention|team-mention|issue-link)\b|data-hovercard-type="(?:user|team|issue|pull_request|discussion)"/

export function notifies(html) {
  return NOTIFYING_HTML_RE.test(html)
}

function labelNames(issue) {
  return (issue.labels ?? [])
    .map((label) => (typeof label === `string` ? label : label.name))
    .filter(Boolean)
}

function header(upstream, issue) {
  const login = issue.user?.login ?? `ghost`
  const opened = (issue.created_at ?? ``).slice(0, 10)
  const labels = labelNames(issue).map(
    (name) => `\`${name.replace(/`/g, ``)}\``
  )
  const lines = [
    marker(upstream, issue.number),
    `> Mirrored from [${upstream}#${issue.number}](${upstreamUrl(upstream, issue.number)}), opened by \`${login}\` on ${opened}.`,
    `> The discussion stays upstream. This issue tracks the fix in this fork.`,
  ]
  if (labels.length) lines.push(`> Upstream labels: ${labels.join(`, `)}`)
  return lines.join(`\n`)
}

function truncate(text) {
  return text.length > MAX_BODY_TEXT
    ? `${text.slice(0, MAX_BODY_TEXT)}\n\n_Truncated: read the rest upstream._`
    : text
}

export function mirrorBody(upstream, issue) {
  const text =
    truncate(rewriteMarkdown(issue.body ?? ``, upstream).trim()) ||
    `_No description upstream._`
  return `${header(upstream, issue)}\n\n${text}\n`
}

// The upstream text as one code block, where GitHub renders nothing: for a
// body whose rewrite still renders a mention or a reference.
export function plainMirrorBody(upstream, issue) {
  const text = truncate((issue.body ?? ``).trim())
  const longestRun = Math.max(
    2,
    ...[...text.matchAll(/`+/g)].map((match) => match[0].length)
  )
  const fence = `\``.repeat(longestRun + 1)
  return `${header(upstream, issue)}\n\n_Shown as plain text: its markup could not be copied without notifying upstream._\n\n${fence}text\n${text}\n${fence}\n`
}

async function render({ github, owner, repo }, text) {
  const { data } = await github.rest.markdown.render({
    text,
    mode: `gfm`,
    context: `${owner}/${repo}`,
  })
  return String(data)
}

// The first candidate body that fits and that GitHub renders without a
// mention or reference.
async function safeBody(target, upstream, issue) {
  for (const [build, plain] of [
    [mirrorBody, false],
    [plainMirrorBody, true],
  ]) {
    const body = build(upstream, issue)
    if (body.length > MAX_ISSUE_BODY) continue
    if (!notifies(await render(target, body))) return { body, plain }
  }
  return null
}

async function ensureLabel({ github, owner, repo }, name) {
  try {
    await github.rest.issues.getLabel({ owner, repo, name })
  } catch (error) {
    if (error.status !== 404) throw error
    await github.rest.issues.createLabel({
      owner,
      repo,
      name,
      ...LABELS[name],
      request: { retries: 0 },
    })
  }
}

const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms))

// A refusal that passes: GitHub's primary limit (no requests left) or its
// secondary one. Any other refusal, such as an organisation's IP allow list,
// fails the run.
export function rateLimited(error) {
  if (error?.status === 429) return true
  if (error?.status !== 403) return false
  return (
    error.response?.headers?.[`x-ratelimit-remaining`] === `0` ||
    /rate limit/i.test(error.message ?? ``)
  )
}

// `upstreamGithub` reads the upstream repository and nothing else. An
// organisation's IP allow list refuses a token from another repository's
// workflow, while a public repository reads without one.
export async function run({
  github,
  upstreamGithub = github,
  core,
  owner,
  repo,
  upstream,
  maxCreate = 25,
  dryRun = false,
  pause = wait,
}) {
  const target = { github, owner, repo }
  const [upstreamOwner, upstreamRepo] = upstream.split(`/`)
  const sameRepo = (name) => name.toLowerCase() === upstream.toLowerCase()

  const mirrors = new Map()
  const ours = await github.paginate(github.rest.issues.listForRepo, {
    owner,
    repo,
    state: `all`,
    per_page: 100,
  })
  for (const issue of ours) {
    if (issue.pull_request || issue.user?.login !== MIRROR_AUTHOR) continue
    const source = parseMarker(issue.body)
    if (!source || !sameRepo(source.repo)) continue
    const known = mirrors.get(source.number)
    if (!known || issue.number < known.number) mirrors.set(source.number, issue)
  }

  let upstreamIssues
  try {
    upstreamIssues = await upstreamGithub.paginate(
      upstreamGithub.rest.issues.listForRepo,
      {
        owner: upstreamOwner,
        repo: upstreamRepo,
        state: `open`,
        sort: `created`,
        direction: `asc`,
        per_page: 100,
      }
    )
  } catch (error) {
    if (!rateLimited(error)) throw error
    // A partial list would read as closed upstream, so nothing changes.
    core.warning(
      `${upstream}: rate limited listing its issues, so this run changes nothing.`
    )
    return {
      created: [],
      planned: [],
      plain: [],
      skipped: [],
      flagged: [],
      unflagged: [],
      remaining: null,
      deferredLabels: 0,
    }
  }
  const open = upstreamIssues
    .filter((issue) => !issue.pull_request)
    .sort((a, b) => a.number - b.number)
  const openNumbers = new Set(open.map((issue) => issue.number))

  const missing = open.filter((issue) => !mirrors.has(issue.number))
  const toCreate = missing.slice(
    0,
    Math.max(0, Math.min(maxCreate, MAX_CREATE_PER_RUN))
  )

  const toFlag = []
  const toUnflag = []
  for (const [number, mirror] of mirrors) {
    if (mirror.state !== `open`) continue
    const flagged = labelNames(mirror).includes(UPSTREAM_CLOSED_LABEL)
    if (!openNumbers.has(number) && !flagged) toFlag.push(mirror)
    if (openNumbers.has(number) && flagged) toUnflag.push(mirror)
  }
  const closedUpstream = toFlag.slice(0, MAX_LABEL_WRITES_PER_RUN)
  const reopenedUpstream = toUnflag.slice(
    0,
    MAX_LABEL_WRITES_PER_RUN - closedUpstream.length
  )
  const deferredLabels =
    toFlag.length +
    toUnflag.length -
    closedUpstream.length -
    reopenedUpstream.length

  const verb = dryRun ? `Would` : `Will`
  core.info(
    `${upstream}: ${open.length} open issues, ${mirrors.size} mirrored here.`
  )
  core.info(
    `${verb} mirror ${toCreate.length} of ${missing.length} missing, flag ${closedUpstream.length} closed upstream, unflag ${reopenedUpstream.length} reopened.`
  )

  const created = []
  const plain = []
  const skipped = []
  if (!dryRun && toCreate.length) await ensureLabel(target, MIRROR_LABEL)
  for (const issue of toCreate) {
    const safe = await safeBody(target, upstream, issue)
    if (safe === null) {
      skipped.push(issue.number)
      core.warning(
        `Skipped ${upstream}#${issue.number}: no body fits and renders without notifying upstream.`
      )
      await pause(1000)
      continue
    }
    if (safe.plain) plain.push(issue.number)
    // Upstream text never reaches the log: a line holding `::command::`
    // would be read as a workflow command.
    if (dryRun) {
      core.info(`Would mirror ${upstream}#${issue.number}`)
      await pause(1000)
      continue
    }
    // No retry: a create that failed after GitHub stored it would post a
    // second copy. A failed run is picked up by the next one's marker lookup.
    const { data } = await github.rest.issues.create({
      owner,
      repo,
      title: issue.title,
      body: safe.body,
      labels: [MIRROR_LABEL],
      request: { retries: 0 },
    })
    created.push(data.number)
    core.info(`Mirrored ${upstream}#${issue.number} as #${data.number}`)
    // GitHub asks for a second between content-creating requests, and
    // limits how fast it renders markdown.
    await pause(1000)
  }
  if (plain.length)
    core.info(
      `Plain text for ${plain.map((n) => `${upstream}#${n}`).join(`, `)}`
    )

  if (!dryRun && closedUpstream.length)
    await ensureLabel(target, UPSTREAM_CLOSED_LABEL)
  for (const mirror of closedUpstream) {
    core.info(`${verb} flag #${mirror.number}: closed or moved upstream`)
    if (dryRun) continue
    await github.rest.issues.addLabels({
      owner,
      repo,
      issue_number: mirror.number,
      labels: [UPSTREAM_CLOSED_LABEL],
    })
    await pause(1000)
  }
  for (const mirror of reopenedUpstream) {
    core.info(`${verb} unflag #${mirror.number}: open upstream again`)
    if (dryRun) continue
    await github.rest.issues.removeLabel({
      owner,
      repo,
      issue_number: mirror.number,
      name: UPSTREAM_CLOSED_LABEL,
    })
    await pause(1000)
  }

  const remaining = missing.length - created.length - skipped.length
  if (remaining > 0)
    core.notice(`${remaining} upstream issues are not mirrored yet.`)
  if (deferredLabels > 0)
    core.notice(`${deferredLabels} label changes wait for the next run.`)

  return {
    created,
    planned: toCreate.map((issue) => issue.number),
    plain,
    skipped,
    flagged: closedUpstream.map((mirror) => mirror.number),
    unflagged: reopenedUpstream.map((mirror) => mirror.number),
    remaining,
    deferredLabels,
  }
}
