'use strict';
const $ = selector => document.querySelector(selector);
const escapeHTML = value => String(value ?? '').replace(/[&<>"']/g, char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]));
const iconPaths = {
 overview:'<rect x="3" y="3" width="18" height="18" rx="2"/><path d="M3 9h18M9 9v12"/>',
 database:'<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v14c0 1.7 3.6 3 8 3s8-1.3 8-3V5M4 12c0 1.7 3.6 3 8 3s8-1.3 8-3"/>',
 layers:'<path d="m12 3 9 5-9 5-9-5 9-5ZM3 12l9 5 9-5M3 16l9 5 9-5"/>',
 network:'<rect x="9" y="2" width="6" height="6" rx="1"/><rect x="2" y="16" width="6" height="6" rx="1"/><rect x="16" y="16" width="6" height="6" rx="1"/><path d="M12 8v4M5 16v-4h14v4"/>',
 activity:'<path d="M2 12h5l3-8 4 16 3-8h5"/>',
 table:'<rect x="3" y="3" width="18" height="18" rx="2"/><path d="M3 9h18M3 15h18M9 9v12"/>',
 terminal:'<rect x="2" y="3" width="20" height="18" rx="2"/><path d="m6 8 4 4-4 4m7 0h5"/>',
 server:'<rect x="3" y="3" width="18" height="7" rx="2"/><rect x="3" y="14" width="18" height="7" rx="2"/><path d="M7 6.5h.01M7 17.5h.01M11 6.5h6M11 17.5h6"/>',
 external:'<path d="M14 3h7v7m0-7L10 14M10 3H5a2 2 0 0 0-2 2v14a2 2 0 0 0 2 2h14a2 2 0 0 0 2-2v-5"/>',
 search:'<circle cx="10.5" cy="10.5" r="6.5"/><path d="m16 16 5 5"/>',
 refresh:'<path d="M20 7v5h-5M4 17v-5h5M6 6a8 8 0 0 1 13 2M5 16a8 8 0 0 0 13 2"/>',
 pause:'<path d="M8 5v14M16 5v14"/>',
 play:'<path d="m8 4 12 8-12 8V4Z"/>',
 download:'<path d="M12 3v12m-5-5 5 5 5-5M4 16v5h16v-5"/>',
 copy:'<rect x="8" y="8" width="12" height="13" rx="2"/><path d="M16 8V5a2 2 0 0 0-2-2H5a2 2 0 0 0-2 2v9a2 2 0 0 0 2 2h3"/>',
 arrow:'<path d="M4 12h16m-6-6 6 6-6 6"/>',
 github:'<path d="M9 19c-4 1-4-2-6-2m12 5v-4a3.5 3.5 0 0 0-1-2.6c3.3-.4 6.8-1.6 6.8-7.3A5.7 5.7 0 0 0 19.3 4 5.3 5.3 0 0 0 19.2.2S18 .8 15 2a14 14 0 0 0-6 0C6 .8 4.8.2 4.8.2A5.3 5.3 0 0 0 4.7 4a5.7 5.7 0 0 0-1.5 4.1c0 5.7 3.5 6.9 6.8 7.3A3.5 3.5 0 0 0 9 18v4"/>'
};
const icon = name => '<svg class="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">'+(iconPaths[name] || iconPaths.server)+'</svg>';
document.querySelectorAll('[data-icon]').forEach(element => { element.innerHTML = icon(element.dataset.icon); });
const number = value => Number(value || 0).toLocaleString(undefined, {maximumFractionDigits:1});
const titles = {overview:['Overview','Live routing and gateway activity.'],shards:['Shards','Inspect key ranges, primaries, and read replicas.'],topology:['Cluster topology','Follow the path from your gateway to every tablet.'],sessions:['Active sessions','Inspect transactions and their participating shards.'],schema:['Virtual schema','Table definitions and their routing columns.'],query:['Query console','Run SQL against the connected cluster.'],gateway:['Gateway runtime','Process statistics and request counters.']};
let snapshot = null;
let samples = [];
let paused = false;
let loading = false;
let lastFetch = 0;
let history = [];
let queryDraft = 'SELECT * FROM users ORDER BY id LIMIT 20;';
let queryResult = '';
let queryRunning = false;
let chartWindow = 5;
const view = () => Object.hasOwn(titles, location.hash.slice(1)) ? location.hash.slice(1) : 'overview';
const matches = value => JSON.stringify(value).toLowerCase().includes($('#filter').value.toLowerCase());
const badge = (text, state = 'good') => '<span class="pill '+state+'"><span class="dot"></span>'+escapeHTML(text)+'</span>';
const empty = text => '<div class="empty">'+escapeHTML(text)+'</div>';
const cell = value => '<span class="mono">'+escapeHTML(value)+'</span>';
const copyAddress = value => cell(value) + '<button class="copy" type="button" data-copy="'+escapeHTML(value)+'" aria-label="Copy address" title="Copy address">'+icon('copy')+'</button>';
function table(headers, rows, emptyMessage = 'No matching records.') {
 return rows.length ? '<div class="data-table"><table><thead><tr>'+headers.map(h=>'<th>'+escapeHTML(h)+'</th>').join('')+'</tr></thead><tbody>'+rows.map(row=>'<tr>'+row.map(c=>'<td>'+c+'</td>').join('')+'</tr>').join('')+'</tbody></table></div>' : empty(emptyMessage);
}
function stat(label, value, unit, detail) {
 return '<article class="stat"><div class="stat-top"><span>'+label+'</span></div><div class="stat-value">'+value+'<small>'+unit+'</small></div><div class="stat-footer">'+detail+'</div></article>';
}
function uptime(seconds) {
 const days = Math.floor(seconds/86400), hours = Math.floor(seconds%86400/3600), minutes = Math.floor(seconds%3600/60);
 return days ? days+'d '+hours+'h' : hours ? hours+'h '+minutes+'m' : minutes ? minutes+'m '+Math.floor(seconds%60)+'s' : Math.floor(seconds)+'s';
}
function topologyMap(large = false) {
 const shards = snapshot.shards.filter(matches);
 return '<section class="panel topology-panel '+(large?'diagram-large':'')+'"><div class="panel-heading"><div><h2>Topology</h2><p>Gateway and registered shard targets</p></div>'+(!large?'<a href="#topology">Inspect '+icon('arrow')+'</a>':'<span class="section-label">etcd discovery</span>')+'</div><div class="topology-map"><div class="map-context"><span>'+escapeHTML(snapshot.schema.keyspace)+'</span><span>'+snapshot.shards.length+' shards</span></div><div class="map-stage"><div class="gateway-node"><span class="node-icon">'+icon('server')+'</span><div><strong>VScale gateway</strong><small>PostgreSQL wire protocol</small></div><span class="dot green"></span></div><div class="connector"></div><div class="shard-nodes">'+shards.map(s=>'<a class="shard-node '+(!s.primary?'node-warning':'')+'" href="#shards"><div class="shard-node-title">'+icon('database')+'<strong>'+escapeHTML(s.shard)+'</strong><span class="dot '+(s.primary?'green':'')+'"></span></div><small>'+escapeHTML(s.primary || 'No primary registered')+'</small><div class="shard-node-range">['+number(s.key_range_start)+', '+number(s.key_range_end)+')</div><span class="node-label">'+(s.primary?'Primary':'Unavailable')+'<span>'+s.replicas.length+' replicas</span></span></a>').join('')+'</div>'+(!shards.length?empty('No shards registered. Start a tablet to join the cluster.'):'')+'</div><div class="map-footer"><span class="dot green"></span><span>'+snapshot.tablets.length+' tablets registered</span><span>From etcd</span></div></div></section>';
}
function shardTable() {
 const shards = snapshot.shards.filter(matches);
 return '<section class="panel full-panel"><div class="panel-heading"><div><h2>Shards <span class="pill neutral">'+snapshot.shards.length+'</span></h2><p>Key ranges and primary endpoints</p></div><a href="#shards">View all '+icon('arrow')+'</a></div>'+table(['Shard / keyspace','Key range','Primary endpoint','Replicas','Routing'],shards.map(s=>['<strong>'+escapeHTML(s.shard)+'</strong><br><span class="muted mono">'+escapeHTML(s.keyspace)+'</span>','<span class="range mono">'+number(s.key_range_start)+' <span></span> '+number(s.key_range_end)+'</span>',s.primary?copyAddress(s.primary):'<span class="muted">Unavailable</span>',s.replicas.length?'<span class="table-pill">'+s.replicas.length+' replicas</span>':'<span class="muted">No replicas</span>',badge(s.primary?'Ready':'Degraded',s.primary?'good':'warn')]),'No shards match this filter.')+'<div class="table-footer"><span>'+shards.length+' of '+snapshot.shards.length+' shards · half-open key ranges [start, end)</span><a href="#schema">VSchema '+icon('arrow')+'</a></div></section>';
}
function trafficChart() {
 const data = samples.filter(s=>s.time > Date.now()-chartWindow*60000);
 const top = Math.max(1, ...data.map(s=>s.rate), ...data.map(s=>s.errorRate));
 const width = 640, height = 214, plotHeight = 166;
 const first = data[0]?.time || Date.now(), duration = Math.max(1, (data.at(-1)?.time || first)-first);
 const x = i => 38+(data[i].time-first)/duration*590, y = value => 12+plotHeight*(1-value/top);
 let svg = '<svg viewBox="0 0 '+width+' '+height+'" role="img" aria-label="Gateway request and error rates sampled in this browser tab">';
 for(let i=0;i<4;i++){const yy=12+i*plotHeight/3;svg+='<line class="chart-gridline" x1="38" y1="'+yy+'" x2="628" y2="'+yy+'"/><text x="27" y="'+(yy+4)+'" text-anchor="end">'+number(top*(1-i/3))+'</text>';}
 if(data.length > 1){
  const line = key => data.map((s,i)=>(i?'L':'M')+x(i).toFixed(1)+' '+y(s[key]).toFixed(1)).join(' ');
  svg+='<path class="chart-area" d="'+line('rate')+' L '+x(data.length-1)+' 178 L 38 178 Z"/><path class="request-line" d="'+line('rate')+'"/><path class="error-line" d="'+line('errorRate')+'"/>';
 }
 if(data.length){const indices=[0,Math.floor((data.length-1)/2),data.length-1];for(const i of new Set(indices))svg+='<text x="'+x(i)+'" y="204" text-anchor="'+(i===0?'start':i===data.length-1?'end':'middle')+'">'+new Date(data[i].time).toLocaleTimeString([], {hour:'2-digit',minute:'2-digit',second:'2-digit'})+'</text>';}
 return svg+'</svg>';
}
function overview() {
 const h=snapshot.health, m=snapshot.gateway.metrics, replicas=snapshot.tablets.filter(t=>t.type!=='PRIMARY').length;
 const rate=samples.length?samples[samples.length-1].rate:0;
 return '<div class="stats-grid">'+stat('Shards',number(h.shards),'',snapshot.shards.filter(s=>s.primary).length+' primaries registered')+stat('Tablets',number(h.tablets),'',snapshot.tablets.filter(t=>t.type==='PRIMARY').length+' primary / '+replicas+' replica')+stat('Requests',number(m.requests),'',number(m.errors)+' errors since restart')+stat('Avg. latency',number(m.average_latency_ms),'ms','Lifetime gateway average')+'</div><div class="two-column">'+topologyMap()+'<section class="panel traffic-panel"><div class="panel-heading"><div><h2>Request traffic</h2><p>Gateway throughput over time</p></div><div class="chart-controls"><label for="chartWindow" class="sr-only">Chart time window</label><select id="chartWindow"><option value="5" '+(chartWindow===5?'selected':'')+'>Last 5 minutes</option><option value="15" '+(chartWindow===15?'selected':'')+'>Last 15 minutes</option></select></div></div><div class="chart-summary"><strong>'+number(rate)+'</strong><span>req / sec</span><span class="chart-summary-note">Live counter samples</span></div><div class="chart">'+trafficChart()+(samples.length<2?'<span class="chart-empty">Waiting for the next sample…</span>':'')+'</div><div class="chart-legend"><span><i></i> Requests</span><span><i class="error-line"></i> Errors</span><span>History collected in this tab</span></div></section></div>'+shardTable()+'<div class="resource-grid">'+resource('Active transactions',number(h.sessions),'Coordinated gateway sessions')+resource('Heap allocation',number(h.memory_mb)+' MB','Current Go process')+resource('Uptime',uptime(h.uptime_seconds),'Started '+new Date(h.started_at).toLocaleTimeString())+'</div>';
}
function resource(label,value,description){return '<article class="panel resource"><h3>'+label+'</h3><strong>'+value+'</strong><p>'+escapeHTML(description)+'</p></article>';}
function shardsView(){return '<div class="notice">Reads prefer registered replicas. Writes and transaction queries use the primary. Registration does not guarantee backend availability.</div><div class="shard-card-grid">'+snapshot.shards.filter(matches).map(s=>'<section class="panel shard-card"><div class="panel-heading"><div><h2>'+escapeHTML(s.shard)+'</h2><p>'+escapeHTML(s.keyspace)+' · ['+number(s.key_range_start)+', '+number(s.key_range_end)+')</p></div>'+badge(s.primary?'Ready':'Degraded',s.primary?'good':'warn')+'</div><div class="status-list"><div class="status-row"><span>Primary</span><span>'+ (s.primary?copyAddress(s.primary):'Unavailable')+'</span></div>'+s.replicas.map(r=>'<div class="status-row"><span>Replica</span><span>'+copyAddress(r)+'</span></div>').join('')+(!s.replicas.length?'<div class="status-row"><span class="muted">No read replicas registered</span><span class="pill neutral">Primary reads</span></div>':'')+'</div></section>').join('')+'</div>'+shardTable();}
function topologyView(){return topologyMap(true)+'<section class="panel full-panel"><div class="panel-heading"><div><h2>Tablet registry</h2><p>Live records discovered through etcd</p></div><span class="section-label">'+snapshot.tablets.length+' TABLETS</span></div>'+table(['ADDRESS','ROLE','KEYSPACE / SHARD','CELL','KEY RANGE'],snapshot.tablets.filter(matches).map(t=>[copyAddress(t.addr),'<span class="table-pill">'+escapeHTML(t.type)+'</span>',cell(t.keyspace+' / '+t.shard),cell(t.cell),cell('['+t.key_range_start+', '+t.key_range_end+')')]),'No tablets registered. Start a tablet to join the cluster.')+'</section>';}
function sessionsView(){return '<div class="resource-grid">'+resource('Active sessions',number(snapshot.sessions.count),'Transactions tracked by the coordinator')+resource('Participating shards',number(snapshot.sessions.sessions.reduce((n,s)=>n+s.shards,0)),'Total shard participants across sessions')+resource('Session lifecycle','Automatic','Completed sessions are released')+'</div><section class="panel"><div class="panel-heading"><div><h2>Transaction sessions</h2><p>Use a PostgreSQL client to open an interactive transaction.</p></div></div>'+table(['SESSION ID','STATE','SHARDS','PARTICIPANTS'],snapshot.sessions.sessions.filter(matches).map(s=>[cell('#'+s.id),badge(s.state.replaceAll('_',' '),'neutral'),number(s.shards),s.shard_addrs.map(cell).join('<br>')]),'No active transactions. New sessions appear here when a client issues BEGIN.')+'</section>';}
function schemaView(){const entries=Object.entries(snapshot.schema.sharded_tables || {}).filter(matches);return '<div class="notice">VSchema maps each sharded table to an integer routing column. Update the VSchema file and restart the gateway to apply changes.</div><section class="panel full-panel"><div class="panel-heading"><div><h2>Sharded tables</h2><p>Keyspace: '+escapeHTML(snapshot.schema.keyspace)+'</p></div><span class="pill neutral">READ ONLY</span></div>'+table(['TABLE','SHARD KEY','ROUTING STRATEGY'],entries.map(([name,key])=>['<strong class="mono">'+escapeHTML(name)+'</strong>',cell(key),'<span class="muted">Integer key range</span>']),'No configured tables match this filter.')+'</section><section class="panel"><div class="panel-heading"><h2>VSchema definition</h2><button class="button small" data-copy="'+escapeHTML(JSON.stringify(snapshot.schema,null,2))+'">' + icon('copy') + ' Copy JSON</button></div><pre class="schema-code">'+escapeHTML(JSON.stringify(snapshot.schema,null,2))+'</pre></section>';}
function gatewayView(){const h=snapshot.health,m=snapshot.gateway.metrics;return '<div class="stats-grid">'+stat('Go routines',number(h.goroutines),'active','Runtime goroutine count')+stat('Heap allocation',number(h.memory_mb),'MB','Memory currently allocated by Go')+stat('Point queries',number(m.point_queries),'requests','Autocommit · one routed shard')+stat('Scatter queries',number(m.scatter_queries),'requests','Autocommit · all routed shards')+'</div><div class="gateway-grid"><section class="panel"><div class="panel-heading"><h2>Gateway components</h2></div><div class="status-list">'+[['Query router','has_router'],['Session manager','has_session_manager'],['Transaction coordinator','has_coordinator']].map(([label,key])=>'<div class="status-row"><span>'+label+'</span>'+badge(snapshot.gateway[key]?'Initialized':'Unavailable',snapshot.gateway[key]?'good':'bad')+'</div>').join('')+'<div class="status-row"><span>Process uptime</span><span class="mono">'+uptime(h.uptime_seconds)+'</span></div></div></section><section class="panel"><div class="panel-heading"><h2>Request summary</h2></div><div class="status-list"><div class="status-row"><span>Requests received<small>Includes transaction control and failed requests</small></span>'+cell(number(m.requests))+'</div><div class="status-row"><span>Request errors</span>'+badge(number(m.errors),m.errors?'warn':'good')+'</div><div class="status-row"><span>Average duration<small>From request entry to response</small></span>'+cell(number(m.average_latency_ms)+' ms')+'</div><div class="status-row"><span>Topology readiness<small>Primary registration for each known shard</small></span>'+badge(h.status==='ok'?'Ready':'Degraded',h.status==='ok'?'good':'warn')+'</div></div></section></div><div class="notice query-history">This development control plane has no authentication. Restrict access to trusted networks. Cross-shard commit coordination is experimental and has no durable recovery log.</div>';}
function render(){
 const current=view();
 document.querySelectorAll('nav a').forEach(a=>{const active=a.dataset.view===current;a.classList.toggle('active',active);if(active)a.setAttribute('aria-current','page');else a.removeAttribute('aria-current');});
 $('#breadcrumb').textContent=current==='schema'?'VSchema':titles[current][0];$('#pageTitle').textContent=titles[current][0];$('#pageDescription').textContent=titles[current][1];
 document.title='VScale · '+titles[current][0];
 document.body.dataset.view=current;
 $('#filter').disabled=current==='query';
 if(!snapshot)return;
 $('#workspaceName').textContent=snapshot.schema.keyspace;$('#navShards').textContent=snapshot.shards.length;$('#navSessions').textContent=snapshot.sessions.count;
 const content=$('#viewContent');content.setAttribute('aria-busy','false');
 if(current==='query'){
  if(!$('#sqlEditor')){content.replaceChildren($('#queryTemplate').content.cloneNode(true));$('#sqlEditor').value=queryDraft;$('#queryResults').innerHTML=queryResult || $('#queryResults').innerHTML;renderHistory();$('#runQuery').disabled=queryRunning;$('#runQuery').innerHTML=icon('play')+'Run query';}
 }else content.innerHTML=({overview,shards:shardsView,topology:topologyView,sessions:sessionsView,schema:schemaView,gateway:gatewayView})[current]();
}
async function refresh(){
 if(loading)return;
 loading=true;$('#refreshIcon').classList.add('spinning');
 try{
  const response=await fetch('/api/overview',{signal:AbortSignal.timeout(8000)});
  if(!response.ok)throw new Error('Control plane returned HTTP '+response.status);
  const next=await response.json();const now=Date.now(), previous=samples.at(-1), metrics=next.gateway.metrics;
  const restarted=previous && (metrics.requests<previous.requests || next.health.started_at!==snapshot?.health.started_at);
  if(restarted)samples=[];
  const prev=samples.at(-1), elapsed=prev?(now-prev.time)/1000:0;
  if(!prev || elapsed>=1)samples.push({time:now,requests:metrics.requests,errors:metrics.errors,rate:elapsed>0?(metrics.requests-prev.requests)/elapsed:0,errorRate:elapsed>0?Math.max(0,metrics.errors-prev.errors)/elapsed:0});
  samples=samples.filter(s=>s.time>now-15*60000);snapshot=next;lastFetch=now;
  $('#connectionBadge').outerHTML='<span id="connectionBadge" class="pill '+(next.health.status==='ok'?'good':'warn')+'"><span class="dot"></span>'+(next.health.status==='ok'?'Routing ready':'Degraded topology')+'</span>';
  $('#errorBanner').hidden=true;$('#lastUpdated').textContent='Updated '+new Date(now).toLocaleTimeString();
  $('#footerStatus').textContent=paused?'Live updates paused':'Snapshots refresh every 5 seconds';render();
 }catch(error){$('#connectionBadge').outerHTML='<span id="connectionBadge" class="pill bad"><span class="dot"></span>Disconnected</span>';$('#errorBanner').textContent=(snapshot?'Showing the last successful snapshot. ':'')+error.message+'. Check that the gateway is running.';$('#errorBanner').hidden=false;$('#footerStatus').textContent=lastFetch?'Last snapshot '+new Date(lastFetch).toLocaleTimeString():'Waiting for the gateway';}
 finally{loading=false;$('#refreshIcon').classList.remove('spinning');}
}
function download(filename,text,type='application/json'){const url=URL.createObjectURL(new Blob([text],{type}));const a=document.createElement('a');a.href=url;a.download=filename;a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);}
function renderHistory(){const list=$('#historyList');if(!list)return;list.className=history.length?'':'empty';list.innerHTML=history.length?history.map((item,i)=>'<div class="history-item"><button data-history="'+i+'" title="Load query">'+escapeHTML(item.sql)+'</button><small>'+escapeHTML(item.status)+' · '+new Date(item.time).toLocaleTimeString()+'</small></div>').join(''):'No queries yet.';}
async function runQuery(){
 if(queryRunning || !$('#sqlEditor'))return;
 queryDraft=$('#sqlEditor').value.trim();if(!queryDraft){$('#sqlEditor').focus();return;}
 queryRunning=true;const button=$('#runQuery');button.disabled=true;button.textContent='Running…';
 let status='Error';
 try{
  const response=await fetch('/api/query',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({sql:queryDraft}),signal:AbortSignal.timeout(12000)});
  const data=await response.json();if(!response.ok || data.error)throw new Error(data.error || 'Query failed');
  status=number(data.duration_ms)+' ms';
  queryResult=data.results.map((result,index)=>'<section class="panel full-panel"><div class="panel-heading"><h2>Result '+(index+1)+'</h2><div class="result-toolbar">'+badge(result.columns.length?result.rows.length+' rows':result.rows_affected+' affected')+'<span class="muted">'+number(data.duration_ms)+' ms</span><button class="button small" data-result="'+index+'">' + icon('download') + ' CSV</button></div></div>'+table(result.columns,result.rows.map(row=>row.map(v=>v===null?'<span class="muted mono">NULL</span>':cell(v))),result.columns.length?'Query completed. No rows returned.':result.rows_affected+' rows affected.')+'</section>').join('') || empty('Statement completed.');
  window.vscaleQueryResults=data.results;
 }catch(error){queryResult='<div class="query-error" role="alert">'+escapeHTML(error.message)+'</div>';}
 finally{queryRunning=false;history.unshift({sql:queryDraft,time:Date.now(),status});history=history.slice(0,10);if($('#queryResults')){$('#queryResults').innerHTML=queryResult;renderHistory();$('#runQuery').disabled=false;$('#runQuery').innerHTML=icon('play')+'Run query';}refresh();}
}
$('#refreshButton').addEventListener('click',refresh);
$('#filter').addEventListener('input',render);
$('#pauseButton').addEventListener('click',()=>{paused=!paused;$('#pauseButton').innerHTML=icon(paused?'play':'pause');$('#pauseButton').setAttribute('aria-label',paused?'Resume live updates':'Pause live updates');$('#pauseButton').title=paused?'Resume live updates':'Pause live updates';$('#liveText').textContent=paused?'Updates paused':'Live updates';$('#liveDot').classList.toggle('green',!paused);$('#footerStatus').textContent=paused?'Live updates paused':'Snapshots refresh every 5 seconds';if(!paused)refresh();});
$('#exportButton').addEventListener('click',()=>{if(snapshot)download('vscale-snapshot-'+new Date().toISOString().replace(/[:.]/g,'-')+'.json',JSON.stringify(snapshot,null,2));});
window.addEventListener('hashchange',()=>{render();window.scrollTo({top:0});});
document.addEventListener('input',event=>{if(event.target.id==='sqlEditor')queryDraft=event.target.value;});
document.addEventListener('change',event=>{if(event.target.id==='chartWindow'){chartWindow=Number(event.target.value);render();}});
document.addEventListener('keydown',event=>{if(event.key==='/' && !['INPUT','TEXTAREA'].includes(document.activeElement.tagName)){event.preventDefault();$('#filter').focus();}if((event.metaKey || event.ctrlKey) && event.key==='Enter' && view()==='query'){event.preventDefault();runQuery();}});
document.addEventListener('click',async event=>{
 const target=event.target.closest('button');if(!target)return;
 if(target.id==='runQuery')runQuery();
 if(target.dataset.sql){$('#sqlEditor').value=target.dataset.sql;queryDraft=target.dataset.sql;$('#sqlEditor').focus();}
 if(target.dataset.history!==undefined){queryDraft=history[Number(target.dataset.history)].sql;$('#sqlEditor').value=queryDraft;$('#sqlEditor').focus();}
 if(target.dataset.copy!==undefined){try{await navigator.clipboard.writeText(target.dataset.copy);const previous=target.innerHTML;target.textContent='Copied';setTimeout(()=>{if(target.isConnected)target.innerHTML=previous;},1200);}catch{target.textContent='Copy unavailable';}}
 if(target.dataset.result!==undefined){const result=window.vscaleQueryResults?.[Number(target.dataset.result)];if(result){const csv=[result.columns,...result.rows].map(row=>row.map(v=>'"'+String(v??'').replaceAll('"','""')+'"').join(',')).join('\r\n');download('vscale-result.csv',csv,'text/csv;charset=utf-8');}}
});
render();refresh();setInterval(()=>{if(!paused && !document.hidden)refresh();},5000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden && !paused)refresh();});
