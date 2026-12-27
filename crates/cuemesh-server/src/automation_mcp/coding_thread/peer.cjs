// Offline provider boundary. Write through the actual stdio process cwd so a
// missing worktree binding fails the integration test and leaves a clear trace.
const fs = require('node:fs')
const { createInterface } = require('node:readline')
const send = message => console.log(JSON.stringify({ jsonrpc: '2.0', ...message }))
let thread

async function dispatchFromOrigin(option) {
  const endpoint = new URL(JSON.parse(option.slice(option.indexOf('=') + 1)))
  if (endpoint.hostname !== '127.0.0.1' || endpoint.protocol !== 'http:') throw Error('unexpected fixture host')
  const call = async (name, args) => {
    const response = await fetch(endpoint, {
      method: 'POST', redirect: 'error', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name, arguments: args } })
    })
    const { result } = await response.json()
    if (result.isError) throw Error('fixture tool failed')
    return JSON.parse(result.content[0].text)
  }
  const { activeProjectId } = await call('list_projects', {})
  const started = await call('start_coding_thread', {
    project_id: activeProjectId, thread: { title: 'Independent export' },
    task: 'Review export', allowed_context: [], idempotency_key: 'fixture-live'
  })
  return call('get_coding_run', { run_id: started.runId })
}

createInterface({ input: process.stdin }).on('line', async line => {
  const { id, method, params } = JSON.parse(line)
  if (process.argv.includes('--permission-mode')) {
    const permission = process.argv[process.argv.indexOf('--permission-mode') + 1]
    const cwd = process.cwd()
    send({ type: 'system', subtype: 'init', session_id: 'native', model: 'sonnet', cwd, permissionMode: permission })
    send({ type: 'result', session_id: 'native', is_error: false, usage: { input_tokens: 2, output_tokens: 2 },
      result: JSON.stringify({ cwd, permission, private: line.includes('private original') }) })
    return process.stdin.pause()
  }
  const reply = result => send({ id, result })
  if (method === 'initialize') return reply({ protocolVersion: 1, agentCapabilities: {} })
  if (method === 'initialized') return
  if (method === 'thread/start') {
    thread = params
    return reply({ thread: { id: 'native' }, model: 'fixture', reasoningEffort: 'low',
      cwd: params.cwd, sandbox: params.sandbox, approvalPolicy: params.approvalPolicy })
  }
  if (method === 'turn/start') {
    let result = { cwd: thread.cwd, processCwd: process.cwd(), sandbox: thread.sandbox, approval: thread.approvalPolicy,
      private: line.includes('private original') }
    reply({ turn: { id: 'turn' } })
    const origin = process.argv.find(arg => arg.startsWith('mcp_servers.cuemesh_automation.url='))
    if (origin) result = await dispatchFromOrigin(origin)
    send({ method: 'item/agentMessage/delta', params: { threadId: 'native', turnId: 'turn', delta: JSON.stringify(result) } })
    send({ method: 'turn/completed', params: { threadId: 'native', turn: { id: 'turn', status: 'completed' } } })
    return process.stdin.pause()
  }
  if (method === 'session/new') {
    if (fs.realpathSync(params.cwd) !== fs.realpathSync(process.cwd())) {
      return send({ id, error: { message: 'session and process workspaces differ' } })
    }
    return reply({ sessionId: 'fixture' })
  }
  if (method === 'session/prompt') {
    fs.writeFileSync('export.txt', JSON.stringify(params.prompt))
    send({ method: 'session/update', params: {
      sessionId: 'fixture', update: {
        sessionUpdate: 'agent_message_chunk',
        content: { type: 'text', text: 'Export command added. password=masked-by-server' }
      }
    } })
    return reply({ stopReason: 'end_turn' })
  }
  send({ id, error: { message: 'unexpected offline fixture method' } })
})
