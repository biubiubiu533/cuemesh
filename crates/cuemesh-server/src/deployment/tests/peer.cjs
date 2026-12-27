// Offline stdio fixture for ACP, Codex model catalog and Claude permission mode.
const fs = require('node:fs');
const path = require('node:path');
const rl = require('node:readline').createInterface({input: process.stdin});
let cwd, servers, contract;
rl.on('line', line => {
  if (process.argv.includes('--fixture-claude')) {
    const mode = process.argv[process.argv.indexOf('--permission-mode')+1];
    const contract = JSON.parse(process.env.CUEMESH_DEPLOYMENT_CONTRACT);
    fs.writeFileSync(path.join(process.env.CLAUDE_CONFIG_DIR, 'fixture.json'),JSON.stringify({mode,contract}));
    console.log(JSON.stringify({type:'system', subtype:'init', session_id:'fixture-native', model:'sonnet',
                                cwd:process.cwd(),permissionMode:mode}));
    console.log(JSON.stringify({type:'result',is_error:false,result:'inspection',session_id:'fixture-native',
                                usage:{input_tokens:1,output_tokens:1}}));
    rl.close();
    return;
  }
  const {id,method,params} = JSON.parse(line);
  if (method === 'initialized') return;
  let result = {};
  if (method === 'initialize') {
    result = {protocolVersion: 1, agentCapabilities: {mcpCapabilities: {http:true}}};
  } else if (method === 'model/list') {
    const model = fs.readFileSync(path.join(process.env.CODEX_HOME, 'fixture-model'),'utf8');
    result = {data:[{model,displayName:model,hidden:false,isDefault:true,
                     defaultReasoningEffort:'medium',supportedReasoningEfforts:[]}],nextCursor:null};
  } else if (method === 'session/new') {
    cwd = params.cwd;
    servers = params.mcpServers;
    contract = params._meta?.['cuemesh/deployment_contract'];
    result = {sessionId: 'fixture'};
  } else if (method === 'session/prompt') {
    const keys = ['HOME','USERPROFILE','CLAUDE_CONFIG_DIR','CODEX_HOME','XDG_CONFIG_HOME',
                  'CUEMESH_MCP_DIR','CUEMESH_SECRETS_DIR','CUEMESH_WORKSPACE','CUEMESH_TOKEN',
                  'FIXTURE_HOST_ONLY','CUEMESH_DEPLOYMENT_CONTRACT'];
    const env = Object.fromEntries(keys.map(k => [k,process.env[k]]));
    const login = path.join(env.CODEX_HOME,'fixture-login');
    const previous = fs.existsSync(login) ? fs.readFileSync(login,'utf8') : null;
    const account = JSON.parse(env.CUEMESH_DEPLOYMENT_CONTRACT).permission_boundary.account_id;
    fs.writeFileSync(login,account);
    fs.writeFileSync('receipt.json',JSON.stringify({
      cwd,processCwd: process.cwd(),env,previous,servers,contract,
      promptContract: params._meta?.['cuemesh/deployment_contract']
    }));
    result = {stopReason:'end_turn'};
  }
  console.log(JSON.stringify({jsonrpc:'2.0',id,result}));
});
