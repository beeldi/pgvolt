import { test } from 'node:test'
import assert from 'node:assert/strict'
import {
  MAX_CREATE_PER_RUN,
  MAX_LABEL_WRITES_PER_RUN,
  MIRROR_AUTHOR,
  MIRROR_LABEL,
  UPSTREAM_CLOSED_LABEL,
  marker,
  mirrorBody,
  notifies,
  parseMarker,
  plainMirrorBody,
  rateLimited,
  rewriteMarkdown,
  run,
  splitCode,
} from './mirror-upstream-issues.mjs'

const UP = `up/electric`
const ZWSP = `\u200b`
const link = (repo, n) =>
  `[${repo}#${n}](https://redirect.github.com/${repo}/issues/${n})`
const rewrite = (text) => rewriteMarkdown(text, UP)

test(`mentions in prose notify no one, code keeps its text`, () => {
  const input = [
    `Hi @alice and @org/team, mail a@b.com`,
    ``,
    `Run \`npm i @scope/pkg\` first.`,
    ``,
    `\`\`\`js`,
    `import x from '@scope/pkg'`,
    `\`\`\``,
    ``,
    `    @indented code`,
    ``,
    `> quoted @bob`,
  ].join(`\n`)
  const out = rewrite(input)
  assert.match(out, new RegExp(`Hi @${ZWSP}alice and @${ZWSP}org/team`))
  assert.match(out, /mail a@b\.com/)
  assert.match(out, /`npm i @scope\/pkg`/)
  assert.match(out, /import x from '@scope\/pkg'/)
  assert.match(out, /^ {4}@indented code$/m)
  assert.match(out, new RegExp(`> quoted @${ZWSP}bob`))
})

test(`issue references point at the upstream issue`, () => {
  assert.equal(rewrite(`see #12.`), `see ${link(UP, 12)}.`)
  assert.equal(rewrite(`(GH-7)`), `(${link(UP, 7)})`)
  assert.equal(rewrite(`other/repo#3`), link(`other/repo`, 3))
  assert.equal(rewrite(`issue#12 &#8203; # 12`), `issue#12 &#8203; # 12`)
  assert.equal(
    rewrite(`https://example.com/page#12 and https://x.dev/#12`),
    `https://example.com/page#12 and https://x.dev/#12`
  )
})

test(`GitHub issue, pull and discussion URLs go through redirect.github.com`, () => {
  assert.equal(
    rewrite(
      `https://github.com/a/b/issues/1 [pr](https://www.github.com/a/b/pull/2#x) http://github.com/a/b/discussions/3`
    ),
    `https://redirect.github.com/a/b/issues/1 [pr](https://redirect.github.com/a/b/pull/2#x) https://redirect.github.com/a/b/discussions/3`
  )
  const untouched = `![s](https://github.com/user-attachments/assets/abc) https://github.com/a/b/blob/main/x.ex#L12`
  assert.equal(rewrite(untouched), untouched)
})

test(`an indented line under a list item is prose`, () => {
  assert.equal(
    rewrite(`- item\n\n    more about @bob #3`),
    `- item\n\n    more about @${ZWSP}bob ${link(UP, 3)}`
  )
})

test(`a fence inside a block quote ends with the quote`, () => {
  const out = rewrite(`> \`\`\`\n> @kept\n\nafter @bob`)
  assert.match(out, /> @kept/)
  assert.match(out, new RegExp(`after @${ZWSP}bob`))
})

test(`a fence left open, or a code span across paragraphs, is prose`, () => {
  assert.equal(rewrite(`\`\`\`\n@bob`), `\`\`\`\n@${ZWSP}bob`)
  assert.equal(
    rewrite(`a \` @bob\n\n@carol \` b`),
    `a \` @${ZWSP}bob\n\n@${ZWSP}carol \` b`
  )
})

test(`splitting keeps every character`, () => {
  for (const sample of [
    `a \`b\` c\n\n\`\`\`\nd\n\`\`\`\n    e\n\n- f\n\n    g\r\n~~~~\nh\n~~~\n~~~~\n`,
    `> \`\`\`\n> x\ny`,
    `\`\`\` \`\n`,
    ``,
  ]) {
    assert.equal(
      splitCode(sample)
        .map((segment) => segment.text)
        .join(``),
      sample
    )
  }
})

const issue = (number, extra = {}) => ({
  number,
  title: `Issue ${number}`,
  body: `Body of ${number} by @someone, see #1`,
  user: { login: `someone` },
  created_at: `2026-10-01T10:00:00Z`,
  labels: [{ name: `bug` }],
  state: `open`,
  ...extra,
})

test(`a mirror body carries its marker, source and labels`, () => {
  const body = mirrorBody(UP, issue(42))
  assert.deepEqual(parseMarker(body), { repo: UP, number: 42 })
  assert.match(body, /opened by `someone` on 2026-10-01/)
  assert.match(body, /Upstream labels: `bug`/)
  assert.match(body, new RegExp(`by @${ZWSP}someone, see \\[up/electric#1\\]`))
  assert.match(
    mirrorBody(UP, issue(1, { body: null })),
    /_No description upstream\._/
  )
  const long = mirrorBody(UP, issue(1, { body: `x`.repeat(70000) }))
  assert.ok(long.length < 65536)
  assert.match(long, /_Truncated: read the rest upstream\._/)
})

test(`a plain body fences the text with a longer fence than it holds`, () => {
  const body = plainMirrorBody(UP, issue(5, { body: `a \`\`\`\` b` }))
  assert.match(body, /\n`````text\na ```` b\n`````\n$/)
})

test(`notifying HTML is recognised`, () => {
  assert.ok(notifies(`<a class="user-mention notranslate" href="x">@a</a>`))
  assert.ok(notifies(`<a class="issue-link js-issue-link">a/b#1</a>`))
  assert.ok(notifies(`<a href="x" data-hovercard-type="pull_request">pr</a>`))
  assert.ok(
    !notifies(`<a href="https://redirect.github.com/a/b/issues/1">x</a>`)
  )
  assert.ok(!notifies(`<code class="notranslate">@a #1</code>`))
})

function fakeGithub({ ours = [], upstream = [], labels = [], render } = {}) {
  const calls = {
    create: [],
    createLabel: [],
    addLabels: [],
    removeLabel: [],
    render: 0,
  }
  const existing = new Set(labels)
  let next = 100
  const github = {
    paginate: async (_method, params) =>
      params.owner === `up` ? upstream : ours,
    rest: {
      issues: {
        listForRepo: () => {},
        getLabel: async ({ name }) => {
          if (existing.has(name)) return {}
          throw Object.assign(new Error(`Not Found`), { status: 404 })
        },
        createLabel: async ({ name }) => {
          existing.add(name)
          calls.createLabel.push(name)
        },
        create: async (args) => {
          calls.create.push(args)
          return { data: { number: next++ } }
        },
        addLabels: async (args) => calls.addLabels.push(args),
        removeLabel: async (args) => calls.removeLabel.push(args),
      },
      markdown: {
        render: async ({ text }) => {
          calls.render++
          return { data: render ? render(text) : `<p>ok</p>` }
        },
      },
    },
  }
  return { github, calls }
}

function fakeCore() {
  const lines = []
  const log = (kind) => (message) => lines.push(`${kind}: ${message}`)
  return {
    lines,
    info: log(`info`),
    notice: log(`notice`),
    warning: log(`warning`),
  }
}

const mirrorOf = (upstreamNumber, extra = {}) => ({
  number: 900 + upstreamNumber,
  body: `${marker(UP, upstreamNumber)}\ntext`,
  labels: [{ name: MIRROR_LABEL }],
  state: `open`,
  user: { login: MIRROR_AUTHOR },
  ...extra,
})

const options = (github, core, extra = {}) => ({
  github,
  core,
  owner: `me`,
  repo: `fork`,
  upstream: UP,
  pause: async () => {},
  ...extra,
})

test(`a run mirrors missing issues oldest first, up to the cap`, async () => {
  const { github, calls } = fakeGithub({
    ours: [
      mirrorOf(2, { state: `closed`, labels: [] }),
      { number: 5, body: `unrelated`, labels: [] },
      { number: 6, body: marker(UP, 9), pull_request: {} },
      // Anyone can open an issue holding a copied marker.
      { number: 7, body: marker(UP, 4), user: { login: `someone` } },
      // Another workflow's issue quoting a marker is no mirror either.
      {
        number: 8,
        body: `Report\n\n${marker(UP, 4)}`,
        user: { login: MIRROR_AUTHOR },
      },
      {
        number: 9,
        body: `\n    ${marker(UP, 4)}\n`,
        user: { login: MIRROR_AUTHOR },
      },
    ],
    upstream: [
      issue(9),
      issue(4),
      issue(2),
      issue(3, { pull_request: {} }),
      issue(1),
    ],
  })
  const core = fakeCore()
  const result = await run(options(github, core, { maxCreate: 2 }))

  assert.deepEqual(
    calls.create.map((args) => parseMarker(args.body).number),
    [1, 4]
  )
  assert.deepEqual(calls.create[0].labels, [MIRROR_LABEL])
  assert.equal(calls.create[0].title, `Issue 1`)
  assert.deepEqual(calls.create[0].request, { retries: 0 })
  assert.deepEqual(calls.createLabel, [MIRROR_LABEL])
  assert.deepEqual(result.created, [100, 101])
  assert.equal(result.remaining, 1)
  assert.ok(
    core.lines.includes(`notice: 1 upstream issues are not mirrored yet.`)
  )
})

test(`a dry run writes nothing and logs no upstream text`, async () => {
  const { github, calls } = fakeGithub({
    ours: [mirrorOf(7)],
    upstream: [issue(1, { title: `::warning::from upstream` })],
  })
  const core = fakeCore()
  const result = await run(options(github, core, { dryRun: true }))
  assert.ok(!core.lines.some((line) => line.includes(`::`)), core.lines)
  assert.deepEqual(result.planned, [1])
  assert.deepEqual(result.flagged, [907])
  assert.equal(calls.create.length, 0)
  assert.equal(calls.createLabel.length, 0)
  assert.equal(calls.addLabels.length, 0)
  assert.equal(calls.render, 1)
})

test(`a mirror is flagged when upstream closes it and unflagged on reopen`, async () => {
  const flagged = [{ name: MIRROR_LABEL }, { name: UPSTREAM_CLOSED_LABEL }]
  const { github, calls } = fakeGithub({
    ours: [
      mirrorOf(1),
      mirrorOf(2, { labels: flagged }),
      mirrorOf(3, { labels: flagged }),
      mirrorOf(4, { state: `closed` }),
    ],
    upstream: [issue(2)],
    labels: [MIRROR_LABEL],
  })
  let pauses = 0
  const result = await run(
    options(github, fakeCore(), { pause: async () => pauses++ })
  )
  assert.equal(pauses, 2)
  assert.deepEqual(result.flagged, [901])
  assert.deepEqual(result.unflagged, [902])
  assert.deepEqual(calls.createLabel, [UPSTREAM_CLOSED_LABEL])
  assert.deepEqual(calls.addLabels[0], {
    owner: `me`,
    repo: `fork`,
    issue_number: 901,
    labels: [UPSTREAM_CLOSED_LABEL],
  })
  assert.equal(calls.removeLabel[0].issue_number, 902)
  assert.equal(calls.create.length, 0)
})

test(`a body that still renders a mention falls back to plain text, or is skipped`, async () => {
  const mention = `<a class="user-mention">@x</a>`
  const plainFirst = fakeGithub({
    upstream: [issue(1)],
    render: (text) => (text.includes(`_Shown as plain text`) ? `ok` : mention),
  })
  const result = await run(options(plainFirst.github, fakeCore()))
  assert.deepEqual(result.plain, [1])
  assert.match(plainFirst.calls.create[0].body, /_Shown as plain text/)

  const never = fakeGithub({ upstream: [issue(1)], render: () => mention })
  const core = fakeCore()
  const skipped = await run(options(never.github, core))
  assert.deepEqual(skipped.skipped, [1])
  assert.equal(never.calls.create.length, 0)
  assert.ok(core.lines.some((line) => line.startsWith(`warning: Skipped`)))
})

test(`a body over GitHub's limit is skipped`, async () => {
  const body = `x`.repeat(55000) + `\``.repeat(5000)
  const { github, calls } = fakeGithub({
    upstream: [issue(1, { body })],
    render: () => `<a class="user-mention">@x</a>`,
  })
  const result = await run(options(github, fakeCore()))
  assert.ok(plainMirrorBody(UP, issue(1, { body })).length > 65536)
  assert.deepEqual(result.skipped, [1])
  assert.equal(calls.render, 1)
  assert.equal(calls.create.length, 0)
})

test(`a run creates at most ${MAX_CREATE_PER_RUN} issues, whatever it is asked`, async () => {
  const upstream = Array.from({ length: MAX_CREATE_PER_RUN + 5 }, (_, k) =>
    issue(k + 1)
  )
  const { github } = fakeGithub({ upstream })
  const result = await run(
    options(github, fakeCore(), { dryRun: true, maxCreate: 10000 })
  )
  assert.equal(result.planned.length, MAX_CREATE_PER_RUN)
})

test(`a run changes at most ${MAX_LABEL_WRITES_PER_RUN} labels`, async () => {
  const flagged = [{ name: MIRROR_LABEL }, { name: UPSTREAM_CLOSED_LABEL }]
  const ours = [
    ...Array.from({ length: MAX_LABEL_WRITES_PER_RUN + 3 }, (_, k) =>
      mirrorOf(k + 1, { number: 1000 + k })
    ),
    mirrorOf(5000, { number: 6000, labels: flagged }),
  ]
  const { github, calls } = fakeGithub({
    ours,
    upstream: [issue(5000)],
    labels: [MIRROR_LABEL, UPSTREAM_CLOSED_LABEL],
  })
  const core = fakeCore()
  const result = await run(options(github, core))
  assert.equal(
    calls.addLabels.length + calls.removeLabel.length,
    MAX_LABEL_WRITES_PER_RUN
  )
  assert.equal(result.deferredLabels, 4)
  assert.ok(
    core.lines.includes(`notice: 4 label changes wait for the next run.`)
  )
})

const refusal = (status, message, headers = {}) =>
  Object.assign(new Error(message), { status, response: { headers } })

test(`upstream is read through its own client, writes through the token`, async () => {
  const { github, calls } = fakeGithub({ upstream: [issue(5)] })
  const read = []
  const upstreamGithub = {
    paginate: async (method, params) => {
      read.push([method, params.owner, params.repo])
      return [issue(1)]
    },
    rest: { issues: { listForRepo: `anonymous list` } },
  }
  const result = await run(options(github, fakeCore(), { upstreamGithub }))
  assert.deepEqual(read, [[`anonymous list`, `up`, `electric`]])
  assert.deepEqual(result.planned, [1])
  assert.equal(calls.create.length, 1)
  assert.equal(calls.render, 1)
})

test(`a rate-limited upstream read changes nothing, another refusal fails`, async () => {
  const flagged = [{ name: MIRROR_LABEL }, { name: UPSTREAM_CLOSED_LABEL }]
  const refusing = (error) => ({
    paginate: async () => {
      throw error
    },
    rest: { issues: { listForRepo: () => {} } },
  })
  for (const error of [
    refusal(403, `Forbidden`, { 'x-ratelimit-remaining': `0` }),
    refusal(403, `You have exceeded a secondary rate limit.`),
    refusal(429, `Too Many Requests`),
  ]) {
    const { github, calls } = fakeGithub({
      ours: [mirrorOf(1), mirrorOf(2, { labels: flagged })],
    })
    const core = fakeCore()
    const result = await run(
      options(github, core, { upstreamGithub: refusing(error) })
    )
    assert.deepEqual(result.flagged, [])
    assert.deepEqual(result.planned, [])
    assert.equal(calls.addLabels.length + calls.removeLabel.length, 0)
    assert.equal(calls.create.length + calls.createLabel.length, 0)
    assert.ok(core.lines.some((line) => line.startsWith(`warning: `)))
  }

  const allowList = refusal(
    403,
    `the organization has an IP allow list enabled, and your IP address is not permitted to access this resource.`,
    { 'x-ratelimit-remaining': `4999` }
  )
  assert.ok(!rateLimited(allowList))
  const { github } = fakeGithub()
  await assert.rejects(
    run(options(github, fakeCore(), { upstreamGithub: refusing(allowList) })),
    allowList
  )
  assert.ok(!rateLimited(refusal(404, `Not Found`)))
})
