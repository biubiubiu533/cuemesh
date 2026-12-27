// Exercise actual scheduler promotion and replay through the headless HTTP
// service. The local model only responds when the corresponding gate opens.
import { resolve } from 'node:path'
import { parseArgs } from 'node:util'
import { check, until, withService } from './loopback.mjs'

const { values } = parseArgs({ options: { exe: { type: 'string' } } })
check(values.exe, 'Pass --exe with a local CueMesh binary')

function gate() {
  let release
  const ready = new Promise(resolve => { release = resolve })
  return { ready, release }
}
const gates = new Map(['worker', 'status', 'first'].map(name => [name, gate()]))
const seen = []
async function model(prompt) {
  const message = prompt.match(/User message: (status|first|second|third)\b/)?.[1] ??
    (prompt.includes('Use five samples.') ? 'adjust' : prompt.includes('Count the samples.') ? 'worker' : null)
  check(message && !seen.includes(message), 'Unexpected or duplicate model input')
  seen.push(message)
  if (gates.has(message)) await gates.get(message).ready
  return 'Handled ' + message
}

await withService(resolve(values.exe), model, async api => {
  const completed = (id, name) => until(name + ' completion', async () => {
    const run = await api('runs/' + id)
    check(['queued', 'running', 'completed'].includes(run.status), 'Unexpected termination')
    if (run.status !== 'completed') return
    check(run.output === 'Handled ' + name, 'Incorrect provider result')
    return run
  })
  try {
    const worker = await api('personal/local/runs', { lane: 'worker', content: 'Count the samples.' })
    await until('worker start', () => seen.includes('worker'))
    const path = 'personal/local/runs/' + worker.id + '/steer'
    const dispatch = note => api(path, { note, idempotency_key: note })
    const forward = () => api(path, { mode: 'forward', note: 'Use five samples.', idempotency_key: 'first' })
    const [start, retry] = await Promise.all([dispatch('status'), dispatch('status')])
    check(start.id === retry.id && start.outcome === 'dispatcher_turn' && !start.cancelled_previous,
      'Concurrent replies did not resolve to one dispatcher')
    await until('dispatcher start', () => seen.includes('status'))
    const first = await dispatch('first')
    const second = await dispatch('second')
    const adjustment = await forward()
    check([first, second, adjustment].every(r => r.outcome === 'queued' && r.input_id && !r.cancelled_previous),
      'Expected three queued inputs')
    check(first.id === start.id && second.id === start.id && adjustment.id === worker.id &&
      new Set([first.input_id, second.input_id, adjustment.input_id]).size === 3, 'Input routing changed')
    check((await api('runs/' + worker.id)).status === 'running', 'Dispatcher interrupted background work')
    gates.get('worker').release()
    await completed(worker.id, 'worker')
    const adjustedId = await until('worker input promotion', async () => (await forward()).next_run_id)
    await completed(adjustedId, 'adjust')
    check((await dispatch('first')).input_id === first.input_id, 'Updated snapshot invalidated the receipt')

    gates.get('status').release()
    await completed(start.id, 'status')
    await until('first follow-up', () => seen.includes('first'))
    // An earlier sibling is still waiting for promotion.
    const third = await dispatch('third')
    gates.get('first').release()
    for (const [note, receipt] of [['first', first], ['second', second], ['third', third]]) {
      const next = await until(note + ' promotion', async () => {
        const replay = await dispatch(note)
        check(receipt.input_id === replay.input_id, 'Follow-up receipt changed')
        return replay.next_run_id
      })
      await completed(next, note)
    }
    check((await dispatch('status')).id === start.id, 'Completed dispatcher started a duplicate')
    check(seen.join(',') === 'worker,status,adjust,first,second,third', 'Message order changed')
    console.log('PASS: one dispatcher, one targeted adjustment, three ordered follow-ups, no duplicate model calls')
  } finally {
    for (const barrier of gates.values()) barrier.release()
  }
})
