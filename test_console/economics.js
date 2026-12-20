'use strict';
window.financeConsole=function(root,d){
 const info=d.info[0],end=info.end, start=info.start, ALL='All properties';
 const el=id=>root.querySelector('#'+id),esc=v=>String(v??'—').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
 const fmt=(v,n=2)=>v==null||!Number.isFinite(+v)?'—':Number(v).toLocaleString('en-US',{minimumFractionDigits:n,maximumFractionDigits:n});
 const money=v=>v==null||!Number.isFinite(+v)?'—':v>0&&v<.005?'<$0.01':(v<0?'−':'')+'$'+fmt(Math.abs(v)),pct=v=>v==null?'—':fmt(v*100,1)+'%',div=(x,y)=>x!=null&&y>0?x/y:null;
 const add=(a,k='usd')=>a.reduce((s,x)=>s+Math.round((+x[k]||0)*1e9),0)/1e9;
 const known=(a,k='usd')=>a.some(x=>x[k]!=null)?add(a,k):null,by=(a,k)=>[...Map.groupBy(a,k)],distinct=(a,k)=>new Set(a.map(x=>x[k])).size;
 const shift=(x,n)=>new Date(Date.parse(x)+86400000*n).toISOString().slice(0,10);
 const mean=a=>a.length?a.reduce((s,x)=>s+x,0)/a.length:null;
 const mid=a=>a.length?mean([...a].sort((x,y)=>x-y).slice(Math.floor((a.length-1)/2),Math.floor(a.length/2)+1)):null;
 const name=x=>x.name, owned=(arr,p)=>arr.filter(x=>x.name===p),nameOf=v=>d.vendors.find(x=>x.code===v)?.label||v;
 const stage={observe:'Image analysis',enhance:'Image enhancement',generate_motion:'Hero motion',direct:'Hero direction',conceive:'Hero concept',assemble:'Hero assembly',narrate:'Hero voice',score_music:'Hero score',landing_page_version:'Landing page',write_copy:'Page copy',acquire_listing:'Listing acquisition',ingest_intake:'Intake',build_guide:'Local guide',narrate_guest_cards:'Guestbook audio',publish_page:'Publishing',notify:'Notifications',social_video:'Reel production',social_publication_copy:'Post copy',social_photo:'Photo sets'};
 const film=['generate_motion','direct','conceive','assemble','narrate','score_music'];
 const all=d.entries.map(x=>({...x,component:stage[x.w]||x.w,usd:x.usd==null?null:+x.usd})),launch=all.filter(x=>x.phase==='Launch');
 const launches=d.props.map(p=>{const r=owned(launch,p.name);return {...p,day:p.live,rows:r,eligible:['generate_motion','assemble','observe','enhance','landing_page_version'].every(w=>known(r.filter(x=>x.w===w))!=null),usd:known(r),gaps:add(r,'gaps')}});
 const cohort=launches.filter(x=>x.eligible), filmRows=r=>r.filter(x=>film.includes(x.w));
 const billLines=d.bills.flatMap(b=>b.lines.map(x=>({...x,vendor:b.vendor,day:b.paid,usd:x.cents/100})));
 const shared=x=>x.class==='platform'||x.class==='credit'&&['railway','claude_team'].includes(x.vendor);
 const reelRows=d.reels.map(v=>({...v,usd:v.usd==null?null:Number(v.usd)}));
 const countJob=(a)=>by(a,x=>x.job).map(([,v])=>v[0]);
 const complete=reelRows.filter(x=>x.finished&&x.usd!=null);
 function perReel(a){return div(known(countJob(a)),a.length)}
 const unitReels=complete.map(v=>({...v,usd:v.usd/complete.filter(x=>x.job===v.job).length}));
 const published=unitReels.filter(v=>v.published).map(v=>({...v,day:v.published}));
 const currentAds=d.campaigns.filter(x=>x.name),corp=d.campaigns.filter(x=>!x.name);
 const names=d.props.map(name), pages=['Executive dashboard','Property lifecycle','PMC portfolios','Production costs','Paid advertising','Platform costs','Profitability','Forecasting','Reports','Reconciliation','Settings'];
 const icons=['▦','⌂','▥','◫','◎','▤','◒','↗','≡','✓','⚙'];
 let page=0,period='December to date',from=info.spendStart,to=end,property=ALL,adView='Property ads',network='All channels',campaign='All campaigns',placement='All placements',ad='All ads',csv=[],detail='',scenario='Expected',saved=[],portfolio='',overhead=false;
 const inside=(x,k='day')=>x[k]>=from&&x[k]<=to, scope=x=>property===ALL||x.name===property;
 const range=a=>a.filter(x=>inside(x)), match=a=>range(a).filter(scope);
 const button=(label,action,value='',cls='link')=>'<button type="button" class="'+cls+'" data-go="'+action+'" data-val="'+esc(value)+'">'+esc(label)+'</button>';
 const go=(label,id)=>button(label,'page',id), pick=p=>button(p,'property',p);
 const options=(items,selected)=>items.map(v=>'<option '+(v===selected?'selected':'')+'>'+esc(v)+'</option>').join('');
 const select=(title,id,items,value)=>'<label>'+title+'<select id="'+id+'">'+options(items,value)+'</select></label>';
 const note=(txt,kind='')=>'<p class="hint '+kind+'">'+esc(txt)+'</p>';
 const box=(s,cls='')=>'<div class="panel '+cls+'">'+s+'</div>';
 const head=(a,b='')=>'<div class="line"><h2>'+esc(a)+'</h2>'+b+'</div>';
 const pair=(a,b)=>'<div class="pair">'+a+b+'</div>';
 const usdDelta=(a,b)=>a==null||b==null||!b?'No prior comparison':(a>b?'+':'')+pct((a-b)/b)+' vs prior period';
 function tiles(values){
 csv.push(...values.map(x=>x.slice(0,3)),[]);
 return '<div class="cards">'+values.map(([k,v,n,id])=>'<'+(id!=null?'button type="button" data-go="page" data-val="'+id+'"':'div')+' class="card"><small>'+esc(k)+'</small><b>'+esc(v)+'</b><span>'+esc(n)+'</span>'+(id!=null?'</button>':'</div>')).join('')+'</div>';
 }
 function grid(title,columns,rows,click=null,empty='No records for this selection.'){
 const cols=columns.split('|');csv.push([title],cols,...rows,[]);
 return (title?head(title):'')+(rows.length?'<div class="table"><table><thead><tr>'+cols.map(h=>'<th>'+esc(h)+'</th>').join('')+'</tr></thead><tbody>'+rows.map((r,i)=>'<tr>'+r.map((x,j)=>'<td>'+(j===0&&click?click(x,i):esc(x))+'</td>').join('')+'</tr>').join('')+'</tbody></table></div>':box(esc(empty),'empty'));
 }
 function bars(title,rows){
 const a=rows.filter(x=>x[1]!=null),m=Math.max(.001,...a.map(x=>x[1]));csv.push([title],...a,[]);
 return box(head(title)+a.map(([k,v])=>'<div class="row"><span>'+esc(k)+'</span><meter aria-label="'+esc(k)+'" value="'+Math.max(0,v)+'" max="'+m+'"></meter><strong>'+esc(money(v))+'</strong></div>').join('')+(!a.length?'No comparable amounts.':''));
 }
 const totals=(rows,k)=>by(rows,k).map(([a,x])=>[a,known(x)]).sort((a,b)=>b[1]-a[1]);
 const mtd=()=>from<=info.spendStart&&to>=info.spendEnd;
 function media(p){
 const a=propertyRows(currentAds,p), daily=range(propertyRows(d.ads,p));
 return mtd()?known(a):known(daily)
 }
 function propertyRows(a,p){return !p||p===ALL?a:owned(a,p)}
 const observed=()=>from<info.deliveryStart||to>info.deliveryEnd?'Partial · daily data Dec 10–19':'Provider reporting days';
 const periodText=()=>mtd()?'Meta · Dec 1–20 only':observed();
 const cashRange=()=>range(d.cash.filter(x=>!x.trial)),fees=()=>range(d.cash);
 const latestLaunch=mean(cohort.map(x=>x.usd)),heroAvg=mean(cohort.map(x=>known(filmRows(x.rows)))),reelAvg=perReel(complete);
 const direct=rows=>known(rows.filter(x=>x.w!=='notify'));
 const prior=()=>{const n=(Date.parse(to)-Date.parse(from))/86400000+1;return all.filter(x=>scope(x)&&x.day>=shift(from,-n)&&x.day<from)};
 function overview(){
 let r=match(all),old=prior(),mediaCost=media(property),cost=direct(r),reels=match(unitReels),amt=known(reels);
 const spent=property===ALL&&mtd()?add(corp):null;
 let h=tiles([['Average launch',money(latestLaunch),cohort.length+' launches with core steps',3],['Average Hero',money(heroAvg),'Included in launch',3],['Finished Reel',money(reelAvg),complete.length+' assets · full history',3],['8 Reels / month',money(burdened*8),'Includes repairs and failures',3]]);
 h+=head('Where the money went',go('View cost report →',8));
 h+=tiles([['Property production',money(cost),usdDelta(cost,direct(old)),1],['Property ads',money(mediaCost),periodText(),4],['Corporate ads',money(spent),property!==ALL?'Company only':mtd()?'Meta + Google · Dec 1–20':'December MTD only',4],['Shared payments',money(property===ALL?known(range(billLines).filter(shared)):null),'Selected company receipts',5]]);
 h+=grid('Property activity','Property|Launch|Reels|Other work|Production|Ads|Recorded total¹|Unpriced',names.filter(p=>property===ALL||p===property).map(p=>{
 const a=owned(r,p),m=media(p),v=direct(a);
 return [p,money(direct(a.filter(x=>x.phase==='Launch'))),money(known(a.filter(x=>x.w==='social_video'))),money(direct(a.filter(x=>x.phase!=='Launch'&&x.w!=='social_video'))),money(v),money(m),money(v==null&&m==null?null:(v||0)+(m||0)),add(a,'gaps')]}),pick);
 h+=note('¹ Only recorded amounts are summed. A dash means no matching evidence. Company marketing and shared services stay outside property totals.');
 h+=pair(bars('Production by activity',totals(r,x=>x.component).slice(0,6)),bars('Monthly production',totals(all.filter(x=>scope(x)&&x.day<=to),x=>x.day.slice(0,7)).sort()));
 h+=head('Financial health',go('Inspect profitability →',6));
 const c=cashRange().filter(x=>property===ALL||scope(x));
 h+=tiles([['Net subscription cash',money(known(c,'amount')),'After refunds · excludes $1 test',6],['Unpriced records',fmt(add(r,'gaps'),0),'Includes possible duplicates',9],['Finished in period',reels.length,money(amt)+' in origin costs',3],['Forecast contribution',money(model(plan).net),'Illustrative month 1 · company',7]]);
 return note('Averages use the full reference sample. Date and property filters apply to recorded activity below.','compact')+h;
 }
 function lifecycle(){
 const selected=property===ALL?names:[property];
 let h=note('Launch runs from the go-live day’s onboarding start through publication, including recovery. Earlier experiments stay separate. Select a property to follow it over time.');
 const r=match(all),a=launches.filter(scope);
 h+=grid('Go-live history · all dates','Property|Live date|Prior work|Launch|After launch|All recorded|Scope',a.map(x=>{const e=owned(all,x.name);return [x.name,x.live,money(known(e.filter(v=>v.phase==='Prior'))),money(x.usd),money(known(e.filter(v=>v.phase==='Service'))),money(known(e)),x.eligible?'Core steps present':'Missing motion · excluded from average']}),pick);
 h+=grid('Launch components · all dates',['Component',...selected,'Eligible average'].join('|'),['Hero video',...Object.keys(stage).filter(k=>!film.includes(k)&&launch.some(x=>x.w===k))].map(k=>{
 const f=l=>known(l.rows.filter(x=>k==='Hero video'?film.includes(x.w):x.w===k));
 return [stage[k]||k,...a.map(x=>money(f(x))),money(mean(cohort.map(f).filter(x=>x!=null)))]}));
 h+=note('Hero includes concept, direction, motion, voice, music and assembly. The average for each component uses only properties with a recorded amount. Image analysis has unresolved prices.');
 h+=grid('Selected period · production detail','Activity|Stage|Vendor|Service|Quantity|Unit|Records|Unpriced|Cost',by(r,x=>[x.component,x.phase,x.vendor,x.part,x.unit].join('|')).sort((a,b)=>add(b[1])-add(a[1])).map(([,v])=>[v[0].component,v[0].phase,nameOf(v[0].vendor),v[0].part,fmt(add(v,'units')),v[0].unit,add(v,'n'),add(v,'gaps'),money(known(v))]));
 h+=reelTable();h+=grid('Publishing · selected dates','Property|Network|Format|Posts|Receipts',by(match(d.pub),x=>[x.name,x.platform,x.kind].join('|')).map(([,v])=>[v[0].name,v[0].platform,v[0].kind,add(v,'n'),add(v,'receipts')]));
 return h;
 }
 function reelTable(){
 return grid('Reels started in period','Property|Created|Reel|Version|Run|Status|Published|Posts|Origin cost¹|Model spec',match(reelRows).map(x=>[x.name,x.day,x.creative,x.version,x.job,x.finished?'Finished':'Unfinished',x.published,x.posts,money(x.finished?unitReels.find(v=>v.creative===x.creative&&v.version===x.version)?.usd:x.usd),x.spec]),pick)+note('¹ A shared run is split evenly among its finished Reels. Publishing on two networks does not duplicate production cost. Unfinished work stays in the ledger.');
 }
 function portfolios(){
 const groups=by(d.props.filter(x=>x.kind==='pmc'),x=>x.portfolio);
 return tiles([['PMC accounts',d.pmcs.length,'Customer accounts'],['Linked properties',add(d.pmcs,'properties'),'In recorded portfolios'],['Launched',add(d.pmcs,'launched'),'With a go-live date'],['Production',money(known(range(all).filter(x=>groups.some(([,p])=>p.some(y=>y.name===x.name))))),'Selected dates']])+
 grid('Management companies','Portfolio|Properties|Launched|Billing coverage',d.pmcs.map(x=>[x.label,x.properties,x.launched,x.launched?'Review billing assignments':'No launched portfolio']))+
 grid('Managed property detail','Property|Portfolio|Launch|Production|Paid media',groups.flatMap(([key,v])=>v.map(x=>[x.name,key,money(launches.find(a=>a.name===x.name)?.usd),money(known(owned(range(all),x.name))),money(media(x.name))])),pick,'No launched PMC properties were present in the source. Owner properties are kept separate.')+
 box(head('Evaluate a PMC offer',go('Open forecasting →',7))+'Use the PMC share and discount controls to test portfolio pricing before onboarding.');
 }
 function production(){
 const rows=cohort.filter(scope);
 const sample=(key,f)=>[key,rows.map(x=>({...x,usd:known(x.rows.filter(f)),gaps:add(x.rows.filter(f),'gaps')})).filter(x=>x.usd!=null)];
 const groups=[['Full launch',rows],sample('Hero video',x=>film.includes(x.w)),...Object.entries(stage).filter(([k])=>!k.startsWith('social_')).map(([k,v])=>sample(v,x=>x.w===k)),['Finished Reel',unitReels.filter(scope)],['Published Reel',published.filter(scope)],['Photo set',[]],['Copy per request',all.filter(x=>scope(x)&&x.w==='social_publication_copy'&&x.usd!=null).flatMap(x=>Array.from({length:x.n},()=>({...x,usd:x.usd/x.n})))]];
 const stats=groups.map(([key,a])=>{
 const ordered=a.filter(x=>x.day<=to).sort((a,b)=>a.day.localeCompare(b.day)),v=ordered.map(x=>x.usd),selected=ordered.filter(x=>x.day>=from);
 const last=n=>mean(ordered.filter(x=>x.day>=shift(to,1-n)).map(x=>x.usd));
 const latest=ordered.at(-1)?.day;
 return [key,v.length,money(mean(v)),money(mid(v)),money(last(30)),money(last(90)),money(mean(ordered.filter(x=>x.day===latest).map(x=>x.usd))),money(mean(selected.map(x=>x.usd))),money(v.length?Math.min(...v):null),money(v.length?Math.max(...v):null),money(mid(v))]});
 const rr=match(unitReels),cost=known(match(all).filter(x=>x.w==='social_video'));
 return tiles([['Launch average',stats[0][2],stats[0][1]+' eligible launches'],['Hero average',stats[1][2],'Six film steps'],['Reel · selected',money(known(rr)==null?null:add(rr)/rr.length),rr.length+' finished Reels'],['All Reel work',money(cost),'Includes failures and repairs']])+
 grid('Cost per output · USD','Component|N|Running mean|Median|30 days|90 days|Latest day|Selected|Low|High|Next estimate',stats,(x)=>button(x,'detail',x))+
 note('Averages run through the selected end date. Next estimate uses the historical median. Select a row for observations. A launch must have recorded motion, assembly, image analysis, enhancement and landing page costs. Missing prices make these estimates provisional. Hero steps are included in the Hero subtotal. Copy rates divide daily totals by requests and use that average within a group. No photo-set benchmark is inferred from caption requests.')+
 (detail?grid(detail+' · observations','Property|Date|Recorded|Unpriced rows', (groups.find(x=>x[0]===detail)?.[1]||[]).filter(x=>x.day<=to).map(x=>[x.name,x.day,money(x.usd),x.gaps]),pick):'')+
 grid('Full history · Reel cost bridge','Finished origin runs|Failed or unfinished|Separate repair work|Recorded Reel work|All-in / finished Reel',[[money(add(countJob(complete))),money(add(countJob(reelRows.filter(x=>!x.finished&&!complete.some(y=>y.job===x.job))))),money(add(all.filter(x=>x.w==='social_video'&&x.part==='Repair'))),money(add(all.filter(x=>x.w==='social_video'))),money(burdened)]])+note('Company benchmark across four active properties. Forecast uses the all-in cost. Origin cost excludes unfinished runs and separate repair jobs.')+
 grid('Launch eligibility','Property|Go-live|Cost|Missing prices|Included',launches.filter(x=>scope(x)&&x.day<=to).map(x=>[x.name,x.day,money(x.usd),x.gaps,x.eligible?'Yes · provisional':'No · incomplete core steps']),pick)+
 grid('Reel production by specification','Specification|Finished|Unfinished|Distinct runs|Allocated finished cost|Per finished Reel|Unfinished run cost',by(match(reelRows),x=>x.spec).map(([k,v])=>{let f=v.filter(x=>x.finished),u=v.filter(x=>!x.finished&&!complete.some(a=>a.job===x.job));return [k,f.length,v.length-f.length,distinct(v,'job'),money(known(countJob(f))),money(perReel(f)),money(known(countJob(u)))]}))+
 pair(bars('Reel costs by step',totals(match(all).filter(x=>x.w==='social_video'),x=>x.part)),bars('Tagged recovery and repair',totals(match(all).filter(x=>x.repair),x=>x.component)))+reelTable();
 }
 function advertising(){
 const corpMode=adView==='Corporate marketing';
 const nav='<div class="pills">'+['Property ads','Corporate marketing'].map(x=>button(x,'adView',x,x===adView?'active':'sub')).join('')+'</div>';
 if(corpMode){
 const a=corp.filter(x=>network==='All channels'||x.network===network);
 const s=d.sources.filter(x=>a.some(y=>y.network===x.network));
 const receipts=billLines.filter(x=>x.class==='acquisition'&&x.day>=info.spendStart&&x.day<=end);
 return nav+note('Company campaigns · Dec 1–20, partial day. This fixed provider window is independent of property filters.')+
 select('Platform','network',['All channels',...new Set(corp.map(x=>x.network))],network)+tiles([['Acquisition ads',money(add(a)),'Ads Manager + Google Ads'],['Tagged forms',add(s,'forms'),'First-touch attribution'],['Verified signups',add(s,'verified'),'Matched first touch'],['Per verified signup',money(div(add(a),add(s,'verified'))),'Directional · small sample']])+
 grid('Corporate marketing · provider spend','Network|Campaign|Spend|Impressions|Clicks|CPC',a.map(x=>[x.network,x.label,money(x.usd),x.impressions,x.clicks,money(div(x.usd,x.clicks))]))+
 grid('Acquisition by platform','Source|Spend|Forms|Per form|Verified|Cost / verified|Paying customers|CAC',d.sources.filter(x=>network==='All channels'||network===x.network).map(x=>{let v=known(ownedNetwork(x.network));return [x.network,money(v),x.forms,money(div(v,x.forms)),x.verified,money(div(v,x.verified)),null,null]}))+
 note('A tagged form is a signup attempt. Source comes from first-touch paid tags or a Google click ID. Unmatched attempts stay separate. A refunded subscription and a $1 test do not establish paying-customer acquisition, lifetime value or payback.')+
 grid('Meta cash comparison · all company campaigns','Delivery|Selected receipts|Difference',[[money(add(ownedNetwork('Meta'))),money(known(receipts)),money(add(ownedNetwork('Meta'))-add(receipts))]])+note('Receipts have different settlement cutoffs. Differences are for investigation and do not represent an additional expense.');
 }
 const b=currentAds.filter(scope),active=d.budgets.filter(x=>scope(x)&&x.start<=end&&x.stop>end);
 const rows=range(d.ads).filter(scope),v=range(d.visits).filter(scope);
 const choices=(l,k)=>[l,...new Set(rows.map(x=>x[k]))];
 const f=rows.filter(x=>(campaign==='All campaigns'||campaign===x.campaign)&&(placement==='All placements'||placement===x.platform)&&(ad==='All ads'||ad===x.ad));
 const performance=x=>[money(known(x)),known(x,'impressions'),known(x,'clicks'),known(x,'views'),x.some(y=>y.views==null)?'Incomplete':money(div(known(x),add(x,'views')))];
 return nav+note('Budget and campaign snapshot · Dec 1–20. The separate daily report below uses selected dates with complete reporting through Dec 19.')+
 tiles([['Active phase budget',money(known(active,'budget')),'Full phase · 30 days'],['Delivered spend',money(known(b)),'Meta · includes partial Dec 20'],['Budget remaining',money(b.length?add(active,'budget')-add(b):null),'Active campaigns only'],['Matched sessions',known(v,'visits'),'Selected reporting days']])+
 grid('Campaign budgets · snapshot','Property|Phase|Start|End|Budget|Spent|Remaining|Funding',d.budgets.filter(scope).map(x=>{const z=x.start>end?0:known(owned(b,x.name));return[x.name,x.phase,x.start,x.stop,money(x.budget),money(z),money(z==null?null:x.budget-z),'Unconfirmed']}),pick)+
 grid('Bookings funnel · selected daily history','Property|Spend|Tagged sessions|Booking clicks¹|Cost / visit|Cost / intent|Reservations|ROAS',by(rows,name).map(([p,x])=>{const y=owned(v,p);return[p,money(add(x)),known(y,'visits'),known(y,'intents'),money(div(add(x),add(y,'visits'))),money(div(add(x),add(y,'intents'))),null,null]}),pick)+
 note('¹ Distinct paid sessions with a redirected booking or availability click. Session attribution matches the property, campaign and creative. There are no linked reservations in this extract. Ad platform views and tagged website sessions use different definitions.')+
 head('Placement detail')+'<div class="tools">'+select('Campaign','campaign',choices('All campaigns','campaign'),campaign)+select('Placement','placement',choices('All placements','platform'),placement)+select('Advertisement','ad',choices('All ads','ad'),ad)+'</div>'+
 grid('Filtered performance','Group|Spend|Impressions|Link clicks|Landing views|Cost / view',f.length?[['Selection',...performance(f)],...by(f,x=>x.platform).map(([k,x])=>[k,...performance(x)])]:[])+
 note(f.filter(x=>x.views==null).length+' placement rows lack landing views. Cost per view is suppressed for affected groups.')+grid('Daily spend · USD','Day|Property|Campaign|Ad|Placement|Spend|Impressions|Clicks|Views',f.map(x=>[x.day,x.name,x.campaign,x.ad,x.platform,money(x.usd),x.impressions,x.clicks,x.views]))+
 grid('Provider to receipt bridge · current month','Property|Full days through Dec 19|Partial-day difference|Ads Manager|Receipts|Delivery less receipts',b.map(x=>{let daily=known(owned(d.ads,x.name)),cash=known(billLines.filter(l=>l.class==='property_ad'&&l.product===x.name&&l.day>=info.spendStart&&l.day<=end));return [x.name,money(daily),money(daily==null?null:x.usd-daily),money(x.usd),money(cash),money(cash==null?null:x.usd-cash)]}),pick)+
 grid('Promoted creative · phase 1','Property|Reels|Origin runs|Production already counted',by(d.boosts.filter(x=>x.phase===1&&scope(x)),name).map(([k,x])=>[k,distinct(x,'creative'),distinct(x,'job'),money(known(unitReels.filter(y=>x.some(z=>z.creative===y.creative))))]),pick)+
 note('Creative production is already in the Reel ledger. Placement IDs are anonymized. Counts sum reported values only. A missing value is never treated as a confirmed zero.');
 }
 function ownedNetwork(n){return corp.filter(x=>x.network===n)}
 function platform(){
 const l=range(billLines),z=fees();
 return tiles([['Shared payments',money(known(l.filter(shared))),'Net of linked plan credits'],['Production plans',money(known(l.filter(x=>x.class==='production_plan'))),'Capacity purchased'],['Credit funding',money(known(l.filter(x=>x.class==='prepaid'))),'Separate from usage'],['Payment fees',money(known(z,'fee')),'Stripe · includes test fees']])+
 grid('Company purchases · selected payments','Provider|Product|Treatment|Paid|Amount',l.filter(x=>!['acquisition','property_ad'].includes(x.class)).map(x=>[nameOf(x.vendor),x.product,x.class.replaceAll('_',' '),x.day,money(x.usd)]))+
 grid('Service periods · reconcile commitments','Provider|Start|End|Net bill|Direct|Shared|Unused|Unassigned',d.cycles.map(x=>[nameOf(x.vendor),x.start_day,x.end_day,money(x.net),money(x.direct),money(x.shared),money(x.unused),money(x.net-x.direct-x.shared-x.unused)]))+
 note('Cash paid for subscriptions and top-ups is shown separately. A plan and usage covered by that plan cannot both be charged to properties. Hosting tiers and unverified capacity are in Reconciliation.');
 }
 function cashHistory(r,linked){
 let running=0,has=false;
 const months=[...new Set([...r,...linked,...match(d.ads)].map(x=>x.day.slice(0,7)))].sort();
 return months.map(k=>{
 const month=x=>x.day.startsWith(k);
 const c=linked.filter(month),work=direct(r.filter(month)),ad=k===info.end.slice(0,7)&&mtd()?media(property):known(match(d.ads).filter(month));
 if(c.length)has=true;
 running+=add(c,'amount')-(work||0)-(ad||0)-add(c,'fee');
 return [k,money(known(c,'amount')),money(work),money(ad),money(known(c,'fee')),money(has?running:null)]
 })
 }
 function profit(){
 const r=match(all),cash=cashRange(),selected=cash.filter(scope),linked=selected.filter(x=>x.name);
 const pool=known(range(billLines).filter(shared)), weights=d.props.map(p=>[p.name,Math.max(0,1+(Date.parse(to)-Date.parse(from>p.live?from:p.live))/86400000)]),den=weights.reduce((s,v)=>s+v[1],0);
 const propertyProfit=(p)=>{
 const a=owned(r,p),payments=owned(linked,p),m=media(p),usd=known(payments,'amount'),fee=known(payments,'fee'),cost=direct(a);
 const share=overhead&&den&&pool!=null?pool*weights.find(x=>x[0]===p)[1]/den:null;
 const contribution=usd==null||cost==null?null:usd-cost-(fee||0)-(m||0);
 return [p,money(known(payments.filter(x=>x.amount>0),'amount')),money(known(payments.filter(x=>x.amount<0),'amount')),money(usd),money(cost),money(m),money(fee),money(contribution),pct(div(contribution,usd)),money(share),money(share==null||contribution==null?null:contribution-share)]};
 return tiles([['Subscription cash',money(known(linked.filter(x=>x.amount>0),'amount')),'Linked gross receipts'],['Refunds',money(known(linked.filter(x=>x.amount<0),'amount')),'Preserved by refund date'],['Linked processing',money(known(linked,'fee')),'Processing only'],['Direct work',money(direct(r)),'Before ad spend']])+
 note('Cash contribution is provisional. Only a matched payment gives a revenue figure. Hidden or unmatched receipts, missing costs, unallocated fees and ad funding can change the result. No list-price revenue is assumed.','amber')+
 button(overhead?'Remove shared expense illustration':'Illustrate shared payments by live days','allocate','','sub')+
 grid('Property cash contribution · selected dates','Property|Gross|Refunds|Net|Work|Media|Processing|Contribution|Margin|Shared¹|After share¹',names.filter(p=>p===property||property===ALL).map(propertyProfit),pick)+
 note('¹ Optional scenario across '+den+' calendar days since launch in the selected window, split across all four properties. This is a cash illustration, not an invoice allocation. Cost of acquisition stays at company level.')+
 grid('Net cash and direct activity over time','Month|Subscription cash|Work|Property media|Processing|Running cash less costs¹',cashHistory(r,linked))+
 note('¹ Subtracts recorded work and media from matched cash accrued in the selection. A running figure appears only once a payment is present. This excludes unmapped costs, shared expenses and corporate advertising.')+
 grid('Stripe activity · company-wide','Date|Assignment|Activity|Cash|Fee',fees().map(x=>[x.day,x.name||(x.trial?'Test payment':'Company'),x.type.replaceAll('_',' '),money(x.amount),money(x.fee)]))+
 note('The $1 test is excluded from subscription cash. The lodging subscription was refunded in full. Standalone fees stay separate. Verified discount schedules, a positive recurring revenue history and linked acquisition data are needed for historical break-even.');
 }
 const copyUnit=add(all.filter(x=>x.w==='social_publication_copy'))/add(all.filter(x=>x.w==='social_publication_copy'),'n');
 const burdened=add(all.filter(x=>x.w==='social_video'))/complete.length;
 const monthlyPlatform=add(billLines.filter(x=>shared(x)&&x.day>=info.spendStart));
 const fieldGroups=[
 ['Scale & pricing', [['base','Existing properties',100],['new','New launches / month',5],['churn','Monthly churn %',2],['price','Monthly price $',279],['mix','PMC share %',0],['discount','PMC discount %',15],['owner','Owner discount %',0],['months','Forecast months',12]]],
 ['Content & launch costs', [['launch','Launch per property $',latestLaunch],['reels','Reels / month',8],['unit','Reel incl. repairs $',burdened],['reuse','Additional footage reuse %',0],['motion','Avoidable motion / Reel $',Math.min(reelAvg,add(all.filter(x=>x.w==='social_video'&&x.vendor==='fal'))/complete.length)],['photos','Photo posts / month',8],['photo','Production / photo post $',0],['copy','Copy / post $',copyUnit],['service','Delivery & repairs / property $',0],['ai','Change in production rates %',0]]],
 ['Advertising & payments',[['first','Month 1 media $',100],['second','Month 2 media $',50],['ads','Ongoing media / property $',0],['fund','Company-funded share %',100],['marketing','Corporate ads / month $',add(corp)],['fee','Effective processing %',0],['cac','Extra acquisition / new property $',0]]],
 ['Platform & operating expenses',[['fixed','Fixed expenses / month $',monthlyPlatform],['variable','Variable overhead / property $',0],['threshold','Capacity increment in properties',100],['step','Cost per extra tier $',0],['staff','Other overhead / month $',0],['goal','Target contribution / month $',100000]]]
 ];
 const fields=fieldGroups.flatMap(g=>g[1]),whole=['base','new','months','threshold','reels','photos'];
 const defaults=Object.fromEntries(fields.map(([key,,v])=>[key,+v.toFixed(6)]));
 const presets={Expected:defaults,Conservative:{...defaults,churn:5,ai:20,new:3,owner:10},Optimistic:{...defaults,churn:1,ai:-10,new:10,reuse:25}};
 const bounds=k=>[k==='ai'?-100:['months','threshold'].includes(k)?1:0,k==='months'?60:['churn','discount','mix','owner','reuse','fund','fee'].includes(k)?100:k==='ai'?500:1000000];
 let plan={...defaults};
 const storage='uplift-cost-scenarios-v2-'+d.edition;
 const valid=p=>p&&fields.every(([k])=>Number.isFinite(p[k])&&p[k]>=bounds(k)[0]&&p[k]<=bounds(k)[1]&&(!whole.includes(k)||Number.isInteger(p[k])));
 try{saved=JSON.parse(localStorage.getItem(storage)||'[]').filter(x=>typeof x.name==='string'&&valid(x.plan)).slice(0,12)}catch{saved=[]}
 function model(p){
 const churn=p.churn/100,retain=1-churn,rate=1+p.ai/100,fp=p.fund/100;
 const billed=p.price*(1-(p.mix*p.discount+(100-p.mix)*p.owner)/10000);
 const reel=Math.max(0,p.unit-Math.min(p.motion,p.unit)*p.reuse/100)*rate;
 const content=p.reels*reel+(p.photos*p.photo+(p.photos+p.reels)*p.copy)*rate+p.service;
 const existing=billed*(1-p.fee/100)-content-p.ads*fp-p.variable;
 const fixed=n=>p.marketing+p.fixed+p.staff+p.step*Math.max(0,Math.ceil(n/p.threshold)-1);
 const months=[];let total=0,n=p.base,prevNew=0;
 for(let i=1;i<=p.months;i++){
 const lost=i===1?0:n*churn;
 n=n-lost+p.new;
 const young=prevNew*retain,established=Math.max(0,n-p.new-young);
 const ads=(p.new*p.first+young*p.second+established*p.ads)*fp;
 const gross=n*billed,servicing=n*content,build=p.new*p.launch*rate,pay=gross*p.fee/100;
 const direct=servicing+build+ads+pay,over=fixed(n)-p.marketing+n*p.variable,marketing=p.marketing+p.new*p.cac;
 const contribution=gross-direct,net=contribution-over-marketing;
 total+=net;months.push({i,n,lost,gross,servicing,build,ads,pay,over,marketing,contribution,net,total});
 prevNew=p.new;
 }
 function threshold(goal){
 const need=fixed(0)+goal;
 if(existing<=0)return null;
 const first=Math.max(1,Math.ceil(need/existing));
 if(first<=p.threshold)return first;
 const gain=existing*p.threshold-p.step;
 if(gain<=0)return null;
 const tiers=Math.max(0,Math.ceil((need-existing*p.threshold)/gain-1e-10));
 return Math.ceil((need+tiers*p.step)/existing-1e-10);
 }
 const effective=p.new?p.marketing/p.new+p.cac:null;
 let balance=effective==null?null:-p.launch*rate-effective,payback=null;
 if(balance!=null)for(let i=1;i<=120;i++){
 balance+=(existing+(p.ads-(i===1?p.first:i===2?p.second:p.ads))*fp)*retain**(i-1);
 if(balance>=0){payback=i;break}
 }
 return {...months[0],months,billed,existing,content,reel,breakEven:threshold(0),target:threshold(p.goal),total,effective,payback};
 }
 function editor(){
 return '<div class="editor">'+fieldGroups.map(([group,items],i)=>'<details '+(i===0?'open':'')+'><summary>'+group+'</summary><div class="inputs">'+items.map(([k,label])=>'<label>'+label+'<input id="param-'+k+'" type="number" data-param="'+k+'" value="'+plan[k]+'" min="'+bounds(k)[0]+'" max="'+bounds(k)[1]+'" step="'+(whole.includes(k)?'1':'any')+'"></label>').join('')+'</div></details>').join('')+'</div>';
 }
 const menus=()=>'<div class="tools">'+Object.keys(presets).map(k=>button(k,'preset',k,scenario===k?'active':'sub')).join('')+button('Reset','preset','Expected','sub')+'</div>';
 const scenarioControl=()=>'<div class="tools"><label>Scenario name<input id="scenarioName" maxlength="40" placeholder="My forecast"></label>'+button('Save scenario','save','','active')+(saved.length?select('Saved scenarios','saved',['Choose…',...saved.map(x=>x.name)],'Choose…')+button('Remove selected','remove','','sub'):'')+'</div><p id="feedback" role="status"></p>';
 function forecast(){
 return note('Planning scenario · assumes paying properties. The scenario starts with partial December costs. Unknown fees, overhead, photo costs and later ads start at zero. Fill in the missing rates before relying on contribution.')+menus()+editor()+scenarioControl()+'<div id="results">'+results()+'</div>';
 }
 function projection(m){
 if(m.length<2)return '';
 const lo=Math.min(0,...m.map(x=>x.net)),hi=Math.max(1,...m.map(x=>x.gross));
 const y=n=>151-(n-lo)/(hi-lo)*136;
 const line=(k,color)=>'<polyline stroke="'+color+'" stroke-width="3" stroke-linejoin="round" fill="none" points="'+m.map((x,i)=>[12+696*i/(m.length-1),y(x[k])].join(',')).join(' ')+'"/>';
 return box(head('Projected revenue and contribution')+'<svg viewBox="0 0 720 180" role="img" aria-label="Monthly revenue in navy and contribution in teal. Exact amounts in the following table."><line x1="12" x2="708" y1="'+y(0)+'" y2="'+y(0)+'" stroke="#9cafb2"/>'+line('gross','#18384f')+line('net','#00866e')+'<text x="12" y="174" fill="#526b7b" font-size="12">Month 1</text><text x="708" text-anchor="end" y="174" fill="#526b7b" font-size="12">Month '+m.length+'</text></svg>'+note('Final month · navy revenue '+money(m.at(-1).gross)+' · teal contribution '+money(m.at(-1).net)));
 }
 function results(){
 csv=[['Forecast · USD',scenario,'Source edition',d.edition],...fields.map(([k,l])=>[l,plan[k]]),[]];
 const m=model(plan),mm=m.months;
 let h=tiles([['Month 1 revenue',money(m.gross),fmt(m.n,0)+' paying properties'],['Operating contribution',money(m.net),pct(div(m.net,m.gross))+' of revenue'],['Break-even',fmt(m.breakEven,0),'Mature properties · no launches'],['Target size',fmt(m.target,0),money(plan.goal)+' / month']]);
 const missing=['photo','service','fee','staff','variable','step'].filter(k=>!plan[k]).map(k=>fields.find(f=>f[0]===k)[1].replace(/ [\$%]$/,''));
 if(missing.length)h+=note('Zero assumptions still in this model · '+missing.join(', ')+'. Add your costs before relying on contribution.','amber');
 h+=tiles([['Mature property',money(m.existing),'After variable costs / month'],['Reel after reuse',money(m.reel),'Per finished output'],['Acquisition per launch',money(m.effective),'Corporate budget ÷ new + extra'],['Expected payback',m.payback?m.payback+' mo':'—','Survival weighted · 120 mo limit']]);
 h+=grid('Month 1 cost bridge','Production|Launches|Property ads|Payment fees|Direct contribution|Corporate acquisition|Overhead|Net contribution',[[m.servicing,m.build,m.ads,m.pay,m.contribution,m.marketing,m.over,m.net].map(money)]);
 h+=projection(mm);
 h+=grid('Monthly projection · '+scenario,'Month|Active|Churned|Revenue|Builds|Content|Property ads|Fees|Company ads + CAC|Overhead|Contribution|Cumulative',mm.map(x=>[x.i,fmt(x.n,1),fmt(x.lost,1),...[x.gross,x.build,x.servicing,x.ads,x.pay,x.marketing,x.over,x.net,x.total].map(money)]));
 h+=grid('Scale comparison · mature portfolio','Properties|Monthly revenue|Annualized|Servicing|Property media|Corporate ads|Platform + staff|Processing|Net / month|Margin',[100,500,1000,5000].map(base=>{const x=model({...plan,base,new:0,months:1});return [fmt(base,0),...[x.gross,x.gross*12,x.servicing,x.ads,x.marketing,x.over,x.pay,x.net].map(money),pct(div(x.net,x.gross))]}));
 h+=grid('Compare plans','Scenario|Horizon|Price after discounts|Month 1 revenue|Month 1 contribution|Horizon total|Mature break-even', [{name:'Current inputs',plan},...Object.entries(presets).map(([name,plan])=>({name,plan})),...saved].map(x=>{let a=model(x.plan);return [x.name,x.plan.months,money(a.billed),money(a.gross),money(a.net),money(a.total),fmt(a.breakEven,0)]}));
 return h+note('Month 1 starts with established properties plus new launches. Churn applies from month 2. New cohorts use first and second month ad budgets before ongoing media. Reuse reduces the avoidable motion portion only. Break-even excludes growth and churn. Dashes indicate an unavailable or unreachable result. Saved scenarios stay on this device.');
 }
 function reports(){
 const a=match(all),group=(rows)=>by(rows,x=>x.day.slice(0,7)).sort();
 const r=range(d.ads).filter(scope);
 const report=group(a).map(([k,v])=>{const m=r.filter(x=>x.day.startsWith(k));
 return [k,money(known(v.filter(x=>x.phase==='Launch'))),money(known(v.filter(x=>x.phase==='Prior'))),money(known(v.filter(x=>x.phase==='Service'))),money(direct(v)),money(k===info.end.slice(0,7)&&mtd()?media(property):known(m)),add(v,'n'),add(v,'gaps')]});
 return grid('Monthly cost history','Month|Launch|Prior work|Service|Production|Property media|Events|Unpriced',report)+
 grid('Workflow costs','Workflow|Provider|Service|Units|Measure|Recorded USD|Unpriced',by(a,x=>[x.w,x.vendor,x.part,x.unit].join('|')).sort((a,b)=>add(b[1])-add(a[1])).map(([,v])=>[v[0].w,nameOf(v[0].vendor),v[0].part,fmt(add(v,'units')),v[0].unit,known(v)?.toFixed(8),add(v,'gaps')]))+
 grid('Daily property ledger','Day|Property|Stage|Workflow|Provider|Part|Recovery tag|Units|Measure|Events|Missing|USD',a.map(x=>[x.day,x.name,x.phase,x.w,x.vendor,x.part,x.repair?'Yes':'',x.units,x.unit,x.n,x.gaps,x.usd]),pick);
 }
 function reconcile(){
 const bills=d.bills.filter(x=>inside(x,'paid')),lines=range(billLines),c=range(all);
 const linesFor=(v,k)=>known(lines.filter(x=>x.vendor===v&&x.class===k));
 const vnames=[...new Set([...d.vendors.map(x=>x.code),...d.entries.map(x=>x.vendor)])];
 return tiles([['Payment evidence',money(known(bills,'amount')),bills.length+' selected documents'],['Property ad receipts',money(linesFor('meta','property_ad')),'By payment date'],['Corporate Meta receipts',money(linesFor('meta','acquisition')),'Partial settlements'],['Unpriced events',fmt(add(c,'gaps'),0),'Review missing usage']])+
 grid('Historical ad controls · Dec 10–19','Property|Daily placements|Reported control|Ad count|Difference|Receipts in selection',by(d.audit,x=>x.property).map(([p,x])=>{let daily=add(owned(d.ads,p));return [p,money(daily),money(add(x,'control')),x.length,money(daily-add(x,'control')),money(known(lines.filter(l=>l.class==='property_ad'&&l.product===p)))]}))+
 note('Provider totals cover complete days. Receipt cutoffs and calendar days differ. Compare the columns separately. Do not add the two measures.')+
 grid('Payment register','Paid|Vendor|Reference|Source|Revision|Amount|Lines',bills.map(b=>[b.paid,nameOf(b.vendor),b.ref,b.evidence,b.revision,money(b.amount),add(b.lines,'cents')===Math.round(b.amount*100)?'Balanced':'Mismatch']))+
 grid('Vendor coverage','Provider|Category|Property ledger|Unpriced|Payments|Basis|Evidence',vnames.map(x=>{let v=d.vendors.find(y=>y.code===x),r=c.filter(y=>y.vendor===x),b=bills.filter(y=>y.vendor===x);return [nameOf(x),v?.bucket,money(known(r)),add(r,'gaps'),money(known(b,'amount')),v?.basis,b.length?'Payment evidence':d.controls.some(y=>y.vendor===x)?'Provider check':r.length?'Usage only':'Unverified']}))+
 grid('Provider checks · independent of billed amounts','Provider|From|Through|Scope|Basis|USD|Checked',d.controls.filter(x=>x.end_day>=from&&x.start_day<=to).map(x=>[nameOf(x.vendor),x.start_day,x.end_day,x.scope,x.basis,money(x.usd),x.checked_at.slice(0,10)]));
 }
 function settings(){
 return head('Model assumptions',go('Edit forecast →',7))+grid('Planning inputs','Assumption|Baseline|Current',fields.map(([k,label])=>[label,defaults[k],plan[k]]))+
 box(head('How to read these numbers')+
 note('Recorded amounts come from metered requests priced at available rates. Unpriced events are excluded from dollar sums and reported separately. Charges, credit funding and provider delivery are separate measures.')+
 note('Illustrative inputs include 100 existing paying properties, five new properties per month, 2% churn and $279 list price. Monthly corporate spend and fixed overhead start from selected December records without extrapolation. These are editable assumptions, not observed monthly totals.')+
 note('Expenses use measured production costs. Absolute creation windows run from the launch-day build start to go-live. Component prices include recoveries in that window. An older build lacks motion evidence. No scheduled collection of Production data runs from this Test console.')+
 note('Financial data is private. Scenario inputs save locally on this browser only. Use Export CSV to preserve assumptions and results.'))+
 grid('Source windows','Source|Coverage|Treatment',[
 ['Production activity',start+' to '+end+' · 12:25 p.m. ET','Four active customer properties · private extract'],
 ['Meta and Google Ads',info.spendStart+' to '+info.spendEnd+' · partial','Campaign spend from provider dashboards'],
 ['Placement metrics',info.deliveryStart+' to '+info.deliveryEnd,'Daily ad history, provider dates'],
 ['Stripe','Aug 1 – Dec 20 · partial','Balance transactions, fees and refunds'],
 ['Invoices and receipts','Selected periods','Payment evidence and credits'],
 ['Reference edition',d.edition,'Separate from operational Test jobs']]);
 }
 const screens=[overview,lifecycle,portfolios,production,advertising,platform,profit,forecast,reports,reconcile,settings];
 function draw(){
 const filters=![7,10].includes(page)&&!(page===4&&adView==='Corporate marketing');
 const filterProp=[0,1,3,4,6,8].includes(page)&&filters;
 csv=[['UpliftStays · Test',pages[page],d.edition,filters?from:'',filters?to:'',filterProp?property:'Company-wide'],[]];
 const tools=filters?'<div class="tools">'+select('Period','window',['December to date','Last 30 days','Last 90 days','Previous month','Full history','Custom'],period)+
 '<label>From<input type="date" id="from" min="'+start+'" max="'+end+'" value="'+from+'"></label><label>Through<input type="date" id="to" min="'+start+'" max="'+end+'" value="'+to+'"></label>'+
 (filterProp?select('Property','pselect',[ALL,...names],property):'')+button('Reset','reset','','sub')+'</div>':'';
 const scroll=root.querySelector('nav')?.scrollLeft||0;
 root.innerHTML='<div class="shell"><aside><div class="brand">Financial reporting</div><nav aria-label="Financial reports">'+pages.map((x,i)=>'<button data-go="page" data-val="'+i+'" aria-pressed="'+(i===page)+'"><i aria-hidden="true">'+icons[i]+'</i>'+esc(x)+'</button>').join('')+'</nav><div class="stamp">Private review<br>USD · Eastern time</div></aside><article><div class="top"><div><h1>'+pages[page]+'</h1><p>Test · actual records through '+esc(end)+' · partial day</p></div>'+button('Export CSV','csv','','active')+'</div>'+tools+'<div id="output">'+screens[page]()+'</div></article></div>';
 root.querySelector('nav').scrollLeft=scroll;
 }
 function resetAds(){campaign='All campaigns';placement='All placements';ad='All ads';network='All channels'}
 function download(){
 const csvText=csv.map(r=>r.map(c=>'"'+String(c??'').replace(/^([\s]*[=+@-])/,"'$1").replaceAll('"','""')+'"').join(',')).join('\r\n');
 const a=document.createElement('a');a.download='uplift-'+pages[page].toLowerCase().replaceAll(' ','-')+'-'+d.edition+'.csv';a.href=URL.createObjectURL(new Blob(['\uFEFF'+csvText],{type:'text/csv;charset=utf-8;'}));a.click();setTimeout(()=>URL.revokeObjectURL(a.href),1200);
 }
 function storePlans(){
 try{localStorage.setItem(storage,JSON.stringify(saved));return 'Saved on this device.'}catch{return 'Changes available for this session only.'}
 }
 function inputsValid(){
 const inputs=[...root.querySelectorAll('[data-param]')];
 return inputs.every(i=>i.value!==''&&i.validity.valid);
 }
 root.onclick=e=>{
 const t=e.target.closest('button[data-go]');if(!t)return;
 let k=t.dataset.go,v=t.dataset.val,msg='';
 if(k==='csv'){if(page===7&&!inputsValid())return;return download()}
 if(k==='page'){page=+v;detail='';if(page===4){adView=t.querySelector('small')?.textContent==='Corporate ads'?'Corporate marketing':'Property ads';resetAds()}}
 if(k==='property'){page=1;property=v;resetAds()}
 if(k==='reset'){property=ALL;period='December to date';from=info.spendStart;to=end;resetAds()}
 if(k==='detail')detail=detail===v?'':v;
 if(k==='adView'){adView=v;resetAds()}
 if(k==='allocate')overhead=!overhead;
 if(k==='preset'){scenario=v;plan={...presets[v]}}
 if(k==='save'){
 const nm=el('scenarioName').value.trim();
 if(!nm||nm==='Choose…'||!inputsValid()){el('feedback').textContent='Enter a scenario name and check the model values.';return}
 if(saved.some(x=>x.name===nm)){el('feedback').textContent='Choose a different name to preserve the prior forecast.';return}
 if(saved.length>=12){el('feedback').textContent='Remove one of the 12 saved scenarios first.';return}
 saved.unshift({name:nm,plan:{...plan}});scenario=nm;msg=storePlans()
 }
 if(k==='remove'){let n=el('saved').value;if(n==='Choose…')return;saved=saved.filter(x=>x.name!==n);msg=storePlans()==='Saved on this device.'?'Removed saved scenario.':'Removed for this session.';scenario='Custom'}
 draw();if(msg)el('feedback').textContent=msg;
 if(k==='page'||k==='property'){window.scrollTo(0,0);let nav=root.querySelector('nav');if(nav.scrollWidth>nav.clientWidth)nav.scrollLeft=nav.querySelector('[aria-pressed=true]').offsetLeft-25}
 if(k==='detail'&&detail)Array.from(root.querySelectorAll('h2')).find(x=>x.textContent.endsWith('observations'))?.scrollIntoView({block:'center'});
 };
 root.onchange=e=>{
 let id=e.target.id,v=e.target.value;
 if(id==='window'){
 period=v;to=end;
 if(v==='Last 30 days')from=shift(to,-29);
 if(v==='Last 90 days')from=shift(to,-89);
 if(v==='Full history')from=start;
 if(v==='Previous month'){to=shift(info.spendStart,-1);from=to.slice(0,8)+'01'}
 if(v==='December to date')from=info.spendStart;
 resetAds()
 }else if(id==='from'||id==='to'){
 if(!v||!e.target.validity.valid){draw();return}
 period='Custom';if(id==='from'){from=v;if(from>to)to=v}else{to=v;if(to<from)from=v}resetAds()
 }else if(id==='pselect'){property=v;resetAds()}
 else if(id==='network')network=v;
 else if(id==='placement')placement=v;
 else if(id==='ad')ad=v;
 else if(id==='campaign')campaign=v;
 else if(id==='saved'){
 const x=saved.find(g=>g.name===v);if(!x)return;plan={...x.plan};scenario=v;
 }else return;
 draw();if(id==='saved')el('saved').value=v;
 };
 root.oninput=e=>{
 if(!e.target.dataset.param)return;
 if(!inputsValid()){el('results').innerHTML=note('Check each input. Enter a number within the permitted range.','amber');return}
 for(const i of root.querySelectorAll('[data-param]'))plan[i.dataset.param]=+i.value;
 scenario='Custom';root.querySelectorAll('[data-go=preset]').forEach(b=>b.className='sub');
 el('results').innerHTML=results()
 };
 return {draw};
};
