// A local model response may finish during takeover. Its dispatch evidence
// must commit, while follow-ups and completion stay behind the hold.
import { resolve } from 'node:path'
import { parseArgs } from 'node:util'
import { check, until, withService } from './loopback.mjs'

const { values } = parseArgs({ options: { exe: { type: 'string' } } })
check(values.exe, 'Pass --exe with a local CueMesh binary')

let release
const hold = new Promise(done => { release = done })
const calls = []
async function model(prompt) {
  if (prompt.includes('Only review the second sample.')) {
    calls.push('adjusted')
    return 'Second sample reviewed'
  }
  check(prompt.includes('Review two samples.'), 'Unexpected model request')
  calls.push('initial')
  await hold
  return 'Original result'
}

await withService(resolve(values.exe), model, async api => {
  try {
    const worker = await api('personal/local/runs', { lane: 'worker', content: 'Review two samples.' })
    const run = 'runs/' + worker.id
    const inbox = run + '/control'
    await until('owned provider request', () => calls.length === 1)
    const takeover = await api(inbox, { kind: 'takeover', idempotency_key: 'hold' })
    check(takeover.outcome === 'taken_over' && takeover.actor === 'local-owner', 'Missing takeover')
    const note = { content: 'Only review the second sample.', idempotency_key: 'adjust' }
    const queued = await api(run + '/inputs', note)
    check(queued.control?.reason === 'taken_over', 'Hold missing from original receipt')
    check(queued.outcome === 'queued' && queued.reason === 'taken_over', 'Missing held receipt')
    check((await api(inbox)).deliveries[0].reason === queued.reason, 'Legacy and control views disagree')
    const retry = await api(inbox, { kind: 'steer', source: 'desktop', idempotency_key: 'adjust',
      payload: { content: note.content } })
    check(retry.id === queued.control.id && retry.input_id === queued.input_id, 'Duplicate adjustment')
    release()
    const history = 'sessions/' + worker.session_id + '/events.json?after=-1'
    await until('provider dispatch evidence', async () => (await api(history)).events
      .some(e => e.event_type === 'prompt.started' && e.data.run_id === worker.id))
    check((await api(run)).status === 'running' && calls.length === 1, 'Hold was bypassed')
    const resumed = await api(inbox, { kind: 'hand_back', idempotency_key: 'resume' })
    check(resumed.outcome === 'handed_back', 'Hand-back failed')
    const next = await until('follow-up delivery', async () => (await api(run + '/inputs', note)).next_run_id)
    const result = await until('follow-up result', async () => {
      const status = await api('runs/' + next)
      return status.status === 'completed' && status.output
    })
    check(result === 'Second sample reviewed' && calls.join(',') === 'initial,adjusted', 'Duplicate provider turn')
    const ledger = await api(inbox)
    check(ledger.events.map(e => e.kind).join(',') === 'takeover,steer,hand_back', 'Control order changed')
    check(ledger.events.every((event, i) => event.seq === i + 1 && event.run_id === worker.id), 'Wrong scope')
    check(ledger.deliveries[0].next_run_id === next, 'Lost delivery reference')
    const late = await api(inbox, { kind: 'cancel', idempotency_key: 'late' })
    check(late.outcome === 'refused' && late.reason === 'terminal_run', 'Terminal run changed')
    console.log('PASS: held model acknowledgement, one resumed follow-up, ordered controls and terminal refusal')
  } finally {
    release()
  }
})
