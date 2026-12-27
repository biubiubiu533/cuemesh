// A single process owns a single thread. Keep a tool open until the test
// releases it. A fallback has to arrive via turn/start on this same thread.
const assert = require('node:assert/strict')
const fs = require('node:fs')
const path = require('node:path')
const send = frame => console.log(JSON.stringify(frame))
const threadId = 'thread-' + process.pid
let turnId, scenario, busy = false, submitted = false
const event = (method, data) => send({method, params: {threadId, turnId, ...data}})
const finish = delta => {
  event('item/agentMessage/delta', {delta})
  event('turn/completed', {turn: {id: turnId, status: 'completed'}})
}
const tool = {type: 'commandExecution', id: 'active', command: 'fixture'}
const dynamic = {type: 'dynamicToolCall', id: 'dynamic', tool: 'fixture'}
require('node:readline').createInterface({input:process.stdin}).on('line', line => {
  const {id,method,params} = JSON.parse(line)
  if (method === 'initialize' || method === 'config/read') return send({id,result:{}})
  if (method === 'initialized') return
  if (method === 'thread/start') {
    assert(!turnId)
    return send({id,result:{thread:{id:threadId}, sandbox:params.sandbox, approvalPolicy:params.approvalPolicy}})
  }
  assert.equal(params.threadId, threadId)
  if (method === 'turn/start') {
    if (turnId) {
      assert.equal(turnId, 'original')
      assert(submitted)
      assert(!busy)
      assert(JSON.stringify(params.input).includes('adjust'))
      turnId = 'fallback'
      send({id,result:{turn:{id:turnId}}})
      return finish('received once')
    }
    assert(!fs.existsSync(path.join(__dirname, 'release')), 'new process for a same-thread continuation')
    scenario = JSON.stringify(params.input)
    turnId = 'original'
    send({id,result:{turn:{id:turnId}}})
    busy = true
    event('item/started', {item:tool})
    if (scenario.includes('overlap-fixture')) {
      event('item/started', {item:dynamic})
      event('item/completed', {item:tool})
      // A duplicate or unrelated result must not release another tool's slot.
      event('item/completed', {item:tool})
    }
    const check = setInterval(() => {
      if (!fs.existsSync(path.join(__dirname, 'release'))) return
      clearInterval(check)
      busy = false
      event('item/completed', {item:scenario.includes('overlap-fixture') ? dynamic : tool})
    }, 20)
    return
  }
  assert.equal(method,'turn/steer')
  assert.equal(params.expectedTurnId, 'original')
  assert.equal(params.input[0].text, 'adjust')
  assert(!busy && !submitted)
  submitted = true
  if (scenario.includes('unconfirmed-fixture')) {
    return finish('original completed')
  }
  if (scenario.includes('late-accept-fixture')) {
    finish('adjusted')
    return send({id,result:{turnId}})
  }
  if (scenario.includes('reject-fixture')) {
    send({id,error:{message:'turn mismatch'}})
    return finish('original completed')
  }
  if (scenario.includes('ended-fixture')) {
    finish('original completed')
    return send({id,error:{message:'turn already completed'}})
  }
  if (scenario.includes('mismatch-fixture')) {
    send({id,result:{turnId:'different'}})
    return finish('original completed')
  }
  send({id,result:{turnId}})
  finish('adjusted')
})
