'use strict';
const $=id=>document.getElementById(id);
const tabs=['Overview','Property production','Ongoing marketing','Platform costs','Vendor reconciliation'];
const esc=value=>String(value??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const money=v=>v==null?'—':v>0&&v<.005?'<$0.01':new Intl.NumberFormat('en-US',{style:'currency',currency:'USD'}).format(v);
const sum=(rows,k='amount')=>rows.reduce((v,r)=>v+Math.round(Number(r[k]||0)*1e9),0)/1e9;
const known=(rows,k='amount')=>rows.some(r=>r[k]!=null)?sum(rows,k):null;
const grouped=(rows,key)=>[...Map.groupBy(rows,key).entries()];
const uniq=(rows,k)=>new Set(rows.map(r=>r[k]).filter(Boolean)).size;
const today=()=>new Intl.DateTimeFormat('sv-SE',{timeZone:'America/New_York'}).format(new Date());
const shift=(day,n)=>new Date(Date.parse(day)+n*86400000).toISOString().slice(0,10);
const dateET=s=>new Intl.DateTimeFormat('sv-SE',{timeZone:'America/New_York'}).format(new Date(s));
let data,token,config,tab=0,request=0,csv=[],timer;
const snapshot=window.COST_SNAPSHOT;
function options(id,all,pairs){
 const old=$(id).value;
 $(id).replaceChildren(new Option(all,''),...pairs.map(([id,name])=>new Option(name,id)));
 if(pairs.some(x=>x[0]===old))$(id).value=old;
}
function refreshOptions(){
 options('account','All accounts',data.accounts.map(a=>[a.id,a.name]));
 const a=$('account').value, state=$('status').value.toLowerCase();
 const props=data.properties.filter(p=>(!a||a===p.account_id||data.costs.some(r=>r.property_id===p.id&&r.account_id===a))&&
 (state==='all'||(state==='archived'?p.archived:!p.archived&&p.status===state)));
 options('property','All properties',props.map(p=>[p.id,p.name+(props.filter(q=>q.name===p.name).length>1?' · '+p.id.slice(0,6):'')]));
}
function table(title,columns,rows,ids=[]){
 const heads=columns.split('|');
 csv.push([title],heads,...rows,[]);
 return '<h2>'+esc(title)+'</h2>'+(rows.length?'<div class="table"><table><thead><tr>'+heads.map(h=>'<th>'+esc(h)+'</th>').join('')+'</tr></thead><tbody>'+rows.map((row,i)=>'<tr>'+row.map((v,j)=>'<td>'+(ids[i]&&j===0?'<button data-pid="'+esc(ids[i])+'">'+esc(v)+'</button>':esc(v))+'</td>').join('')+'</tr>').join('')+'</tbody></table></div>':'<p class="box">No matching records in this period.</p>');
}
function cards(rows){
 csv.push(...rows,[]);
 return '<div class="cards">'+rows.map(([title,val,note])=>'<div class="card"><small>'+esc(title)+'</small><b>'+esc(val)+'</b><p>'+esc(note)+'</p></div>').join('')+'</div>';
}
function chart(title,rows){
 const max=Math.max(.01,...rows.map(x=>x[1]));
 csv.push([title],...rows,[]);
 return '<h2>'+esc(title)+'</h2><div class="box">'+(rows.map(([label,v])=>'<div class="row"><span>'+esc(label)+'</span><meter aria-label="'+esc(label)+'" max="'+max+'" value="'+v+'"></meter><b>'+esc(money(v))+'</b></div>').join('')||'No measured activity.')+'</div>';
}
function bars(rows,key){return grouped(rows,key).filter(([,v])=>known(v)!=null).map(([k,v])=>[k,sum(v)]).sort((a,b)=>b[1]-a[1])}
function render(){
 if(!data)return;
 const a=$('account').value,pid=$('property').value;
 const props=data.properties.filter(p=>[...$('property').options].some(o=>o.value===p.id)&&(!pid||pid===p.id));
 const ids=new Set(props.map(p=>p.id)),belongs=r=>ids.has(r.property_id);
 const name=id=>{const title=data.properties.find(p=>p.id===id)?.name;return title?title+(data.properties.filter(p=>p.name===title).length>1?' · '+id.slice(0,6):''):'Unassigned'};
 const label=v=>data.vendors.find(x=>x.code===v)?.label||v;
 const costs=data.costs.filter(r=>belongs(r)&&(!a||a===r.account_id)&&r.bucket!=='Platform');
 const orphan=data.costs.filter(r=>!r.property_id&&r.bucket!=='Platform');
 const ads=data.ads.filter(r=>belongs(r)&&r.currency==='USD');
 const outputs=data.outputs.filter(belongs),runs=data.publishedRuns.filter(belongs),builds=data.builds.filter(belongs);
 const bills=data.bills, lines=bills.flatMap(b=>b.lines.map(l=>({...l,vendor:b.vendor,amount:l.cents/100})));
 const cls=k=>lines.filter(l=>l.class===k);
 const component=(x,...want)=>money(known(x.filter(r=>want.includes(r.bucket))));
 const anomalies=costs.filter(r=>r.unpriced>0);
 const byProperty=props.map(p=>[p,costs.filter(r=>r.property_id===p.id)]).sort((a,b)=>sum(b[1])-sum(a[1]));
 const platform=lines.filter(l=>l.class==='platform'||l.class==='credit'&&['railway','claude_team'].includes(l.vendor));
 const proof=data.audit;
 const stripe=data.controls.filter(x=>x.vendor==='stripe'&&x.source_key.startsWith('balance-')&&x.start_day>=data.start&&x.end_day<=data.end);
 const delivered=lines.filter(x=>x.class==='delivery'||x.class==='credit'&&x.vendor==='zernio');
 const basis=sum(data.serviceDays,'days');
 const days=byProperty.map(([p,x])=>[p,x,sum(data.serviceDays.filter(d=>d.property_id===p.id&&(!a||a===d.account_id)),'days')]);
 const warnings=[anomalies.length?sum(anomalies,'unpriced')+' unpriced '+(sum(anomalies,'unpriced')===1?'event':'events'):'',data.ads.some(x=>belongs(x)&&x.currency!=='USD')?'Foreign or missing currencies excluded':'',ads.some(x=>!x.observed_at||Date.parse(data.asOf)-Date.parse(x.observed_at)>172800000&&x.day>=shift(dateET(data.asOf),-2))?'Recent ad data needs refresh':'',ads.some(x=>x.amount==null)?'Incomplete ad spend':''].filter(Boolean);

 csv=[['UpliftStays · Test',tabs[tab],data.start,data.end,tab<3?$('property').selectedOptions[0].text:'Company-wide']];
 $('tabs').innerHTML=tabs.map((t,i)=>'<button aria-pressed="'+(i===tab)+'" data-tab="'+i+'">'+esc(t)+'</button>').join('');
 for(const k of ['account','property','status'])$(k).disabled=tab>=3;
 $('notice').textContent=(snapshot?'Private snapshot':'Test ledger')+' · '+data.start+' through '+data.end+' ET · '+(tab<3?'Company receipts are separate from Test activity.':'Company-wide billing evidence. Property filters do not apply.')+' Updated '+new Date(data.asOf).toLocaleString('en-US',{timeZone:'America/New_York'})+' ET';
 let h='<h1>'+esc(tabs[tab])+'</h1>';
 if(tab<3&&pid)h+='<p><button data-pid="" class="sub">All properties</button> &nbsp; '+esc(name(pid))+'</p>';
 if(tab<3&&warnings.length)h+='<p class="warn">'+esc(warnings.join(' · '))+'</p>';
 if(tab===0){
 h+=cards([['Property activity',money(known(costs)),'Recorded Test work, excluding media'],['Reel work',component(costs,'Reels'),'Includes retries and repairs'],['Test paid media',money(known(ads)),ads.length?'Daily USD placement history':'No matched Test ad data'],['Unpriced events',sum(costs,'unpriced'),'Separate from '+sum(costs,'zeroes')+' zero entries']]);
 h+='<p class="warn">Amounts include estimates. Missing data is shown as a dash. Test jobs and real company invoices have different scopes. Shared fees are excluded from property activity.</p>';
 h+=table('Property activity','Property|Build & recovery|Reels|Photos & copy|Publishing|Other work|Test total|Ads|Unpriced',byProperty.map(([p,x])=>[name(p.id),component(x,'Initial build','Launch recovery'),component(x,'Reels'),component(x,'Photos & carousels','Post copy'),component(x,'Publishing'),component(x,'Review','Experiments','Standalone & edits'),money(known(x)),money(known(ads.filter(r=>r.property_id===p.id))),sum(x,'unpriced')]),byProperty.map(x=>x[0].id));
 if(basis&&known(platform)!=null){
 const pool=sum(platform);
 h+='<details><summary>Illustrate shared costs by assigned service days</summary><p>Scenario v1 · '+basis+' Test assignment days across all accounts. Each assigned calendar day counts once per property and account. Distributes '+esc(money(pool))+' of selected shared receipts across Test days for comparison only. No charges are posted.</p>';
 h+=table('Illustration · excludes paid ads','Property|Assigned days|Share|Recorded|Shared illustration|Illustrated cost',days.filter(([,x,n])=>n).map(([p,x,n])=>[name(p.id),n,(100*n/basis).toFixed(2)+'%',money(known(x)),money(n*pool/basis),known(x)==null?'—':money(sum(x)+n*pool/basis)]))+'</details>';
 }else h+='<p>Shared cost allocation unavailable. Verified assignment days and shared payments are both required.</p>';
 h+=chart('Spend by activity',bars(costs,r=>r.bucket));
 h+=chart('Daily activity · Eastern time',bars(costs,r=>r.day).sort());
 h+=table('Who owns the activity','Account|Source|Test cost|Unpriced',grouped(costs,r=>r.account_id+'|'+r.attribution).map(([,x])=>[data.accounts.find(a=>a.id===x[0].account_id)?.name,x[0].attribution,money(known(x)),sum(x,'unpriced')]));
 if(!pid&&!a)h+='<p>Unassigned activity across Test · '+esc(money(known(orphan)))+' · '+sum(orphan,'events')+' events. These are outside the property totals.</p>';
 }
 if(tab===1){
 const completed=builds.filter(x=>x.initial_status==='complete'&&!x.running&&x.steps>1&&x.unpriced===0&&x.amount!=null);
 h+=cards([['Initial runs',builds.length,'By start date'],['Recovery work',component(costs,'Launch recovery'),'By activity date'],['Qualified average',completed.length?money(sum(completed)/completed.length):'—',completed.length+' complete, linked, priced builds'],['Later & separate work',component(costs,'Standalone & edits'),'Confirm attribution before merging']]);
 h+=table('Builds starting in the selected period','Property|Started|Initial state|Steps¹|First attempt|Recovery|Linked total|Open steps|Unpriced',builds.map(x=>[name(x.property_id),dateET(x.began),x.initial_status,x.steps,money(x.first_pass),money(x.recovery),money(x.amount),x.running,x.unpriced]),builds.map(x=>x.property_id));
 h+='<p>¹ Includes the initial run and its descendants across dates. A failed attempt can have a successful recovery. Disconnected work remains separate.</p>';
 h+=table('Inventory and service dates','Property|Status|First build|Go-live|Current service start|Exclusive end|Connected accounts',props.map(x=>[x.name,x.archived?'Archived':x.status,x.first_build&&dateET(x.first_build),x.go_live_at&&dateET(x.go_live_at),x.cycle?.start?.slice(0,10),x.cycle?.end?.slice(0,10),x.channels]),props.map(x=>x.id));
 h+=table('Pre-build activity · included in recorded work','Property|Vendor|Activity|Before first build',costs.filter(x=>x.before_build!=null).map(x=>[name(x.property_id),label(x.vendor),x.bucket,money(x.before_build)]));
 h+=usage(costs.filter(x=>!['Reels','Post copy','Photos & carousels','Publishing'].includes(x.bucket)));
 }
 if(tab===2){
 if(!ads.length&&proof.length)h+='<p class="box">No matched Test ad spend. <button type="button" data-reconcile>View company ad receipts and reporting checks</button></p>';
 const placed=grouped(outputs.filter(x=>x.placements>0),x=>[x.property_id,x.creative,x.version].join('|')).map(([,v])=>v[0]);
 h+=cards([['Reels',component(costs,'Reels'),'Creation and revisions'],['Photo sets',component(costs,'Photos & carousels'),'Includes platform layouts'],['Post copy',component(costs,'Post copy'),'Caption production'],['Paid placements',money(known(ads)),'Media only, USD']]);
 h+=table('Creatives and delivery','Property|Creative|Type|Version|Status|Method|Destinations|Posts|Receipts',outputs.map(o=>[name(o.property_id),o.creative.slice(0,8),o.kind,o.version,o.status,o.method,o.platforms,o.placements,o.receipts]),outputs.map(o=>o.property_id));
 h+=table('Published content · original runs counted once','Property|Unique creatives|Posts|Origin runs|Recorded creative cost|Copy|Unpriced',grouped(placed,r=>r.property_id).map(([k,v])=>{let r=runs.filter(x=>x.property_id===k);return [name(k),uniq(v,'creative'),sum(v,'placements'),r.length,money(known(r)),money(known(r,'copy')),sum(r,'unpriced')]}));
 h+='<p>Original costs include earlier work. Count one creative across Facebook and Instagram. '+data.unlinkedPosts+' Test posts across all properties need origin matching.</p>';
 h+=table('Daily paid media in Test','Property|Day|Platform|Currency|Spend|Checked',data.ads.filter(belongs).map(x=>[name(x.property_id),x.day,x.platform,x.currency,x.currency==='USD'?money(x.amount):x.amount,x.observed_at.slice(0,10)]));
 h+=table('Paid media checks · same reporting window','Property|From|Through|Currency|Days|Reported|Daily sum|Status',data.adChecks.filter(belongs).map(x=>[name(x.property_id),x.starts_on,x.ends_on,x.currency,x.days,x.control,x.daily,!x.account_linked?'Account missing':x.daily==null||x.control==null?'Missing':(Date.parse(x.ends_on)-Date.parse(x.starts_on))/86400000+1!==x.days?'Check days':Math.round((x.control-x.daily)*100)?'Mismatch':'Matched']));
 h+=usage(costs.filter(r=>['Reels','Post copy','Photos & carousels','Publishing'].includes(r.bucket)));
 }
 if(tab===3){
 h+=cards([['Shared receipts',money(known(platform)),'Selected payments, net of attached credits'],['Production plans',money(known(cls('production_plan'))),'Keep separate from credit consumption'],['Prepaid funding',money(known(cls('prepaid'))),'Does not measure usage'],['Company ads',money(known(cls('acquisition'))),'From imported campaign lines']]);
 h+='<p class="warn">These are selected billing records by payment date. They are not full platform costs. More evidence is needed for any unassigned charge and for allocation to individual properties.</p>';
 h+=table('Other company costs · review separately','Type|Amount|Evidence',[
 ['Processor fees',money(known(stripe,'usd')),'Balance transactions by day. Dashboard checks excluded.'],
 ['Delivery net of credits',money(known(delivered)),'Verify historical connections before allocation'],
 ['Unassigned payments',money(known(cls('unassigned'))),'Needs matching to provider usage']]);
 h+=table('Plan, fee and funding lines','Vendor|Description|Treatment|USD',lines.filter(l=>!['property_ad','acquisition'].includes(l.class)).map(l=>[label(l.vendor),l.product,l.class.replaceAll('_',' '),money(l.amount)]));
 h+=table('Operational signals in Test','Product|Accepted or processed|Attempts',data.operations.map(x=>[x.service,x.accepted,x.attempts]));
 h+='<p>These are operational counts from queues and webhooks, grouped by send, creation or due date. Actual Stripe fees require balance transactions. Provider acceptance does not prove delivery.</p>';
 h+=usage(data.costs.filter(x=>x.bucket==='Platform'));
 }
 if(tab===4){
 const verified=proof.filter(r=>r.difference===0);
 h+=cards([['Imported payments',money(known(bills)),bills.length+' documents · selected dates'],['Property ad receipts',money(known(cls('property_ad'))),'Excludes company ads'],['Historical control',money(known(proof,'daily')),verified.length+' of '+proof.length+' ads matched across series'],['Needs assignment',money(known(cls('unassigned'))),'No property split assumed']]);
 h+='<p class="warn">Historical controls cover the stated source window. They never add to Test spend. Receipt line totals and metered use are independent checks.</p>';
 h+=table('Meta · paid receipts versus reporting days','Property|Receipt lines|Daily control|Ad totals|Daily less receipts|Reporting days',grouped(proof,x=>x.property).map(([k,v])=>{let cash=known(cls('property_ad').filter(l=>l.product===k));return [k,money(cash),money(known(v,'daily')),money(known(v,'control')),money(cash==null||data.start>v[0].first_day||data.end<v[0].last_day?null:sum(v,'daily')-cash),v[0].first_day+' – '+v[0].last_day]}));
 h+='<p>Meta receipts can close within a day. See the receipt register for each cutoff. A difference requires investigation and is not an adjustment.</p>';
 if(data.historicalPosts.length){
 const originals=data.historicalPosts, formatCutoff=v=>new Date(v).toLocaleString('en-US',{timeZone:'America/New_York'});
 h+=table('Historical publication check · company activity','Property|Runs|Reels|Posts|Reel production|Copy|Unpriced|From|Cutoff ET',originals.map(x=>[x.property,x.runs,x.creatives,x.placements,money(x.video),money(x.copy),x.unpriced,x.first_day,formatCutoff(x.cutoff)]));
 h+='<p>'+sum(originals,'placements')+' posts used '+sum(originals,'creatives')+' unique Reels from '+sum(originals,'runs')+' originating runs. The '+esc(money(sum(originals,'video')))+' recorded for those runs includes work before publication. It does not add to current Test spend.</p>';
 }
 h+=table('Service periods and residuals','Vendor|Period|Paid|Net service|Direct|Shared|Unused|Unresolved|Evidence',data.cycles.map(x=>[label(x.vendor),x.start_day+' – '+x.end_day,money(x.payment),money(x.net),money(x.direct),money(x.shared),money(x.unused),money(x.residual),x.basis]));
 h+=table('Test rate checks · USD before rounding','Vendor|From|Unit|USD per unit|Quantity|Recorded|At listed rate|Unpriced|Differences',data.rateChecks.map(x=>[label(x.vendor),x.effective_from.slice(0,10),x.unit_name,x.unit_cost,x.units,x.recorded,x.expected,x.unknown,x.different]));
 h+='<p>The rate check covers exact service units with an effective rate. An expected amount cannot resolve an unpriced request.</p>';
 h+=table('Request checks · tracked attempts','Vendor|HTTP status|Attempt|Receipts|Replays excluded|Unpriced',data.requests.map(x=>[label(x.vendor),x.http_status,x.attempt,x.receipts,x.replays,x.unpriced]));
 h+=table('Provider checks · separate from payments','Provider|Scope|From|Through|Basis|USD|Last checked',data.controls.map(x=>[label(x.vendor),x.vendor==='stripe'&&!x.source_key.startsWith('balance-')?'Cross-check only · '+x.scope:x.scope,x.start_day,x.end_day,x.basis,money(x.usd),dateET(x.checked_at)]));
 h+=table('Invoice and receipt register','Paid|Vendor|Reference|Evidence|Line count|Amount|Line check',bills.map(x=>[x.paid,label(x.vendor),x.ref,x.evidence,x.lines.length,money(x.amount),sum(x.lines,'cents')===Math.round(x.amount*100)?'Balanced':'Review']));
 const vendors=[...new Set([...data.vendors.map(v=>v.code),...data.costs.map(x=>x.vendor)])];
 h+=table('Vendor coverage','Vendor|Cost type|Basis|Test ledger|Unpriced|Selected bills|Latest check|Evidence',vendors.map(v=>{const item=data.vendors.find(x=>x.code===v), x=data.costs.filter(r=>r.vendor===v),b=bills.filter(r=>r.vendor===v);return [label(v),item?.bucket,item?.basis,money(known(x)),sum(x,'unpriced'),money(known(b)),[...b.map(k=>k.checked),...data.controls.filter(k=>k.vendor===v).map(k=>k.checked_at)].filter(Boolean).sort().at(-1)?.slice(0,10),b.length?'Document loaded':data.controls.some(k=>k.vendor===v)?'Provider evidence only':x.length?'Usage only':'Unverified']}));
 h+=table('Exceptions · Test','Vendor|Activity|Service|Unpriced events',grouped(data.costs.filter(r=>r.unpriced||r.bucket==='Review'||!r.property_id),r=>[r.vendor,r.bucket,r.service].join('|')).map(([,v])=>[label(v[0].vendor),v[0].bucket,v[0].service,sum(v,'unpriced')]));
 }
 $('report').innerHTML=h;
}
function usage(rows){
 return table('Service detail','Activity|Workflow|Vendor|Service|Units|Unit|Events|Zero|Unknown|Cost',grouped(rows,r=>JSON.stringify([r.bucket,r.workflow,r.vendor,r.service,r.unit_name])).sort((a,b)=>sum(b[1])-sum(a[1])).map(([,v])=>[v[0].bucket,v[0].workflow,v[0].vendor,v[0].service,sum(v,'units'),v[0].unit_name,sum(v,'events'),sum(v,'zeroes'),sum(v,'unpriced'),money(known(v))]));
}
function dates(){
 const range=$('range').value;let end=today(),start=end.slice(0,8)+'01';
 if(range==='Custom')return;
 if(range==='Previous month'){end=shift(start,-1);start=end.slice(0,8)+'01'}
 if(range==='Last 30 days')start=shift(end,-29);
 if(range==='Lifetime')start='2026-01-01';
 if(range==='Service cycle'){
  const c=data?.properties.find(p=>p.id===$('property').value)?.cycle;
  if(!c?.start||!c?.end){$('notice').textContent='Select a property with verified service dates first.';$('range').value='Custom';return}
  start=dateET(c.start);end=dateET(new Date(Date.parse(c.end)-1));
 }
 $('start').value=start;$('end').value=end;
}
function loadData(d){
 for(const k of ['costs','accounts','properties','builds','outputs','publishedRuns','ads','operations','historicalPosts','requests','cycles','rateChecks','adChecks','serviceDays','vendors','bills','controls','audit']) d[k]??=[];
 data=d;$('app').hidden=false;$('login').hidden=true;$('exit').hidden=!!snapshot;
 $('start').value=d.start;$('end').value=d.end;
 refreshOptions();render();
}
async function reload(){
 if(snapshot)return;
 const id=++request;
 $('notice').textContent='Reading Test activity…';
 const r=await fetch(config.url+'/rest/v1/rpc/cost_console_test_report',{method:'POST',cache:'no-store',headers:{apikey:config.key,Authorization:'Bearer '+token,'Content-Type':'application/json'},body:JSON.stringify({first_day:$('start').value,last_day:$('end').value})});
 if(id!==request)return;
 if(!r.ok){if([401,403].includes(r.status))logout();throw Error('Report unavailable. Check your employee access and dates.')}
 const result=await r.json();if(id===request)loadData(result);
}
let model,mode='finance';
function modeSwitch(){
 const show=mode==='finance';
 $('mode').hidden=!token;
 $('mode').textContent=show?'Test ledger':'Financial dashboard';
 $('operational').hidden=show;
 $('economics').hidden=!show;
 if(show)model?.draw();
}
$('mode').onclick=async()=>{
 if(mode==='finance'){
   mode='test';modeSwitch();
   try{if(!data)await reload()}catch{$('notice').textContent='Test ledger unavailable. Reopen the dashboard.'}
 }else {mode='finance';modeSwitch()}
};
async function getEconomics(){
 const original=token;
 const r=await fetch(config.url+'/rest/v1/rpc/cost_console_test_economics',{method:'POST',cache:'no-store',headers:{apikey:config.key,Authorization:'Bearer '+token,'Content-Type':'application/json'},body:'{}'});
 if(!r.ok)throw Error();
 const payload=await r.json();
 if(!token||token!==original)return;
 model=window.financeConsole($('economics'),payload);
 $('exit').hidden=false;$('login').hidden=true;$('app').hidden=false;
 mode='finance';modeSwitch();
}
function logout(){
 model=null;$('mode').hidden=true;$('operational').hidden=false;
 $('economics').hidden=true;$('economics').replaceChildren();
 $('economics').onclick=$('economics').oninput=$('economics').onchange=null;

 const old=token;token=null;data=null;csv=[];request++;clearTimeout(timer);
 $('app').hidden=true;$('exit').hidden=true;$('login').hidden=false;$('report').replaceChildren();
 $('account').replaceChildren();$('property').replaceChildren();$('notice').textContent='';
 if(old)fetch(config.url+'/auth/v1/logout?scope=local',{method:'POST',headers:{apikey:config.key,Authorization:'Bearer '+old}}).catch(()=>{});
}
$('auth').onsubmit=async e=>{
 e.preventDefault();const b=e.target.querySelector('button');b.disabled=true;$('error').textContent='';
 try{
  config=await (await fetch('/config')).json();
  if(config.url!=='https://tdquwfrvjzzzhusyatmq.supabase.co')throw Error();
  const r=await fetch(config.url+'/auth/v1/token?grant_type=password',{method:'POST',headers:{apikey:config.key,'Content-Type':'application/json'},body:JSON.stringify({email:$('email').value.trim(),password:$('pass').value})});
  $('pass').value='';if(!r.ok)throw Error();
  const session=await r.json();token=session.access_token;if(!token)throw Error();
  timer=setTimeout(logout,Math.min(1800,session.expires_in||1800)*1000);
  await getEconomics();
 }catch{logout();$('error').textContent='Unable to open the Test report. Check your authorized employee sign-in.'}
 finally{b.disabled=false;$('pass').value=''}
};
$('exit').onclick=logout;
$('filters').onsubmit=e=>{e.preventDefault();reload().catch(()=>{ $('notice').textContent='Refresh failed. Any results shown still cover '+(data?data.start+' – '+data.end:'the previous dates')+'.' })};
$('range').onchange=()=>{dates();$('filters').requestSubmit()};
for(const k of ['start','end'])$(k).onchange=()=>{$('range').value='Custom';$('notice').textContent='Choose Refresh to apply the new dates.'};
function filterChanged(){
 refreshOptions();
 if(!snapshot&&$('range').value==='Service cycle'){dates();$('filters').requestSubmit();return}
 render();
}
for(const k of ['property','account','status'])$(k).onchange=filterChanged;
$('tabs').onclick=e=>{if(e.target.dataset.tab!==undefined){tab=Number(e.target.dataset.tab);render()}};
$('report').onclick=e=>{if(e.target.hasAttribute('data-reconcile')){tab=4;render();return}if(e.target.dataset.pid!==undefined){$('property').value=e.target.dataset.pid;if(!tab&&$('property').value)tab=1;filterChanged()}};
$('export').onclick=()=>{
 if(!csv.length)return;
 const str=csv.map(r=>r.map(c=>'"'+String(c??'').replace(/^([\s]*[=+@-])/,"'$1").replaceAll('"','""')+'"').join(',')).join('\r\n');
 const a=document.createElement('a');a.download='costs-'+data.start+'-'+data.end+'.csv';
 a.href=URL.createObjectURL(new Blob([str],{type:'text/csv'}));a.click();setTimeout(()=>URL.revokeObjectURL(a.href),1000);
};
if(snapshot){
 for(const x of ['range','start','end'])$(x).disabled=true;
 $('filters').querySelector('button').hidden=true;
 $('range').replaceChildren(new Option('Saved period'));
 loadData(snapshot);
}else dates();
