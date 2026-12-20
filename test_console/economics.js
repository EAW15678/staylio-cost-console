'use strict';
window.financeConsole=function(root,d){
 const info=d.info[0],end=info.end, start=info.start, ALL='All properties';
 const monthStart=end.slice(0,8)+'01',monthLabel=new Intl.DateTimeFormat('en-US',{timeZone:'UTC',month:'long'}).format(new Date(end))+' to date';
 const stamp=s=>s&&Number.isFinite(Date.parse(s))?new Intl.DateTimeFormat('en-US',{timeZone:'America/New_York',month:'short',day:'numeric',year:'numeric',hour:'numeric',minute:'2-digit'}).format(new Date(s))+' ET':'Time unavailable';
 const campaignWindow=info.spendStart+' to '+info.spendEnd,dailyWindow=info.deliveryStart+' to '+info.deliveryEnd,mediaMonth=info.spendEnd.slice(0,7);
 const snapshotTime=stamp(info.readTime),stripeTime=stamp(info.cashTime),activityTime=stamp(info.cutoff);
 const toolsDate=info.toolsTime||'review date unavailable';
 const staleCampaign=info.spendEnd<end?'Campaign data ends '+info.spendEnd+', earlier than the activity cutoff '+end+'. Later company spend is unknown. Property delivery is reported separately through '+info.deliveryEnd+'.':'';
 const provenance=[['Activity through',activityTime],['Campaigns',campaignWindow,'Read',snapshotTime],['Daily property ads',dailyWindow],['Stripe as of',stripeTime],['Tool rates reviewed',toolsDate],...(staleCampaign?[[staleCampaign]]:[]),[]];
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
 const billLines=d.bills.flatMap(b=>{
 const classes=new Set(b.lines.filter(x=>x.class!=='credit'&&x.cents>0).map(x=>x.class));
 return b.lines.map(x=>({...x,vendor:b.vendor,day:b.paid,usd:x.cents/100,
 netClass:x.class==='credit'&&classes.size===1?[...classes][0]:x.class}));
 });
 // The spending window describes campaign activity, never plan coverage.
 // An effective-dated replacement supersedes even an expired predecessor.
 const terms=d.terms||[];
 const categories=['platform','production','delivery','marketing'];
 const labelFor={platform:'Shared platform',production:'Production plans',delivery:'Social delivery',marketing:'Marketing tools'};
 const rateOf=(t,amount)=>+amount/t.duration*(t.unit==='days'?365/12:1);
 const asOf=day=>{
  const active=new Map();
  for(const t of terms){
   const key=JSON.stringify([t.vendor,t.component]);
   if(t.starts<=day&&(!active.has(key)||active.get(key).starts<t.starts))active.set(key,t);
  }
  return [...active.values()].filter(t=>!t.stop_before||day<t.stop_before)
    .map(t=>({...t,usd:rateOf(t,t.amount),allowance:rateOf(t,t.usable)}));
 };
 const schedule=asOf(end);
 const groupCost=(items,c)=>add(items.filter(t=>t.category===c));
 const cents=x=>Math.round((x+1e-9)*100)/100;
 const scheduleCache=new Map();
 function monthTerms(i){
  if(scheduleCache.has(i))return scheduleCache.get(i);
  const first=j=>new Date(Date.UTC(+end.slice(0,4),+end.slice(5,7)-1+j,1)).toISOString().slice(0,10);
  const a=first(i),b=first(i+1),span=Date.parse(b)-Date.parse(a);
  const cuts=[...new Set([a,b,...terms.flatMap(t=>[t.starts,t.stop_before]).filter(s=>s>a&&s<b)])].sort();
  const lines=cuts.slice(0,-1).flatMap((day,k)=>{
   const share=(Date.parse(cuts[k+1])-Date.parse(day))/span;
   return asOf(day).map(t=>({...t,usd:t.usd*share,allowance:t.allowance*share}));
  });
  const m={month:a.slice(0,7),lines,...Object.fromEntries(categories.map(c=>[c,groupCost(lines,c)]))};
  scheduleCache.set(i,m);
  return m;
 }
 const upcoming=terms.filter(t=>t.starts>end).sort((a,b)=>a.starts.localeCompare(b.starts));
 const stale=schedule.filter(t=>t.review_on<=end);
 const termLabel=t=>money(t.amount)+' / '+(t.duration===1?'month':t.duration+' '+t.unit);
 const currentRate=c=>groupCost(schedule,c);
 const termWarning=()=>!schedule.length?note('No operating schedule is available. Forecast totals are incomplete.','amber'):
  note('Monthly equivalents as of '+end+'. Day-based plans use 365 days ÷ 12. Rates continue at the last reviewed price until a change or cancellation is recorded. Estimates include compute, staff seats and delivery. ChatGPT Business seats are unpriced.','compact')+
  (unscheduled.length?note('Payments need plan review · '+unscheduled.join(', ')+'. No recurring rate was assumed.','amber'):'')+
  (stale.length?note('Renewal needs review · '+[...new Set(stale.map(t=>nameOf(t.vendor)))].join(', ')+'. Last rates carried forward for planning.','amber'):'');
 function termSummary(){
  if(!schedule.length)return termWarning();
  return head('Monthly operating costs',go('Explore forecast →',7))+
    tiles([['Current monthly plans',money(add(schedule)),'Before media and usage above plan'],['Shared platform',money(currentRate('platform')),'Includes prepaid terms and estimates'],['Production + delivery',money(currentRate('production')+currentRate('delivery')),'Plan minimums and delivery estimate'],['Corporate tools',money(currentRate('marketing')),'Active pricing before renewals']])+termWarning();
 }
 function termReport(){
  return termSummary()+
   grid('Plan breakdown · independent of payment filters','Provider|Component|Category|Term price|Monthly|Review by|Basis',schedule.map(t=>[nameOf(t.vendor),t.component,labelFor[t.category],termLabel(t),money(t.usd),t.review_on,(t.estimated?'Estimate · ':'')+t.evidence]))+
   grid('Scheduled changes · forecast only','Effective|Provider|Component|Next price|Monthly equivalent',upcoming.map(t=>[t.starts,nameOf(t.vendor),t.component,termLabel(t),money(rateOf(t,t.amount))]))+
   grid('Next 12 months · plan budget','Month|Platform|Production plans|Delivery|Marketing tools|Monthly total',Array.from({length:12},(_,k)=>{const m=monthTerms(k+1);return [m.month,...categories.map(c=>money(m[c])),money(add(m.lines))]}))+
   note('Cash below follows payment dates. One-time credit purchases stay out of recurring plans. The forecast offsets included production usage by provider. Rounding individual rows can change the displayed sum by a cent.');
 }
 // Only exact marketing vendor codes are used for company purchases.
 // Keep ad delivery, settlement receipts and purchased credits independent.
 const marketing=(d.marketing||[]).map(x=>({...x})).filter(x=>!['meta','google_ads'].includes(x.vendor));
 for(const [vendor,label] of [['zeely','Zeely'],['invideo','InVideo.ai'],['soro','Soro']]){
  if(!marketing.some(x=>x.vendor===vendor||x.label.toLowerCase().replace(/[^a-z]/g,'').startsWith(vendor)))
   marketing.push({vendor,label,kind:'Review',monthly:null,note:'No plan amount confirmed for this snapshot.'});
 }
 const toolCodes=new Set(marketing.map(x=>x.vendor));
 for(const t of marketing){
  if(terms.some(r=>r.vendor===t.vendor&&r.category==='marketing')&&!schedule.some(r=>r.vendor===t.vendor)){
   t.monthly=0;t.note='No active term on the reporting date.';
  }
 }
 const unscheduled=[...new Set(billLines.filter(l=>l.day<=end&&l.day>=shift(end,-45)&&
  (['production_plan','platform'].includes(l.netClass)||toolCodes.has(l.vendor)&&l.class==='acquisition')&&
  !terms.some(t=>t.vendor===l.vendor)).map(l=>nameOf(l.vendor)))];
 const toolBills=d.bills.filter(x=>toolCodes.has(x.vendor)&&!x.lines.some(y=>y.class==='property_ad')).map(b=>({...b,day:b.paid}));
 for(const [vendor,lines] of by(schedule.filter(t=>t.category==='marketing'),t=>t.vendor)){
  let item=marketing.find(t=>t.vendor===vendor);
  if(!item){item={vendor,label:nameOf(vendor),kind:'Subscription'};marketing.push(item)}
  item.monthly=add(lines);
  item.note=lines.map(t=>t.component+' · '+termLabel(t)+' · '+t.evidence).join(' ');
 }
 const monthlyTools=known(marketing,'monthly');
 const pendingTools=marketing.filter(x=>x.monthly==null&&!/^credits?$/i.test(x.kind));
 const shared=x=>!toolCodes.has(x.vendor)&&x.netClass==='platform';
 const reelRows=d.reels.map(v=>({...v,usd:v.usd==null?null:Number(v.usd)}));
 const countJob=(a)=>by(a,x=>x.job).map(([,v])=>v[0]);
 const complete=reelRows.filter(x=>x.finished&&x.usd!=null);
 function perReel(a){return div(known(countJob(a)),a.length)}
 const unitReels=complete.map(v=>({...v,usd:v.usd/complete.filter(x=>x.job===v.job).length}));
 const published=unitReels.filter(v=>v.published).map(v=>({...v,day:v.published}));
 const currentAds=d.campaigns.filter(x=>x.name),corp=d.campaigns.filter(x=>!x.name);
 const names=d.props.map(name), pages=['Executive dashboard','Property lifecycle','PMC portfolios','Production costs','Paid advertising','Platform costs','Profitability','Forecasting','Reports','Reconciliation','Settings','Corporate marketing'];
 const icons=['▦','⌂','▥','◫','◎','▤','◒','↗','≡','✓','⚙','◇'];
 let page=0,period=monthLabel,from=monthStart,to=end,property=ALL,adView='Property ads',network='All channels',campaign='All campaigns',placement='All placements',ad='All ads',csv=[],detail='',scenario='Expected',saved=[],portfolio='',overhead=false;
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
 const useSnapshot=()=>mtd()&&Math.min(Date.parse(to),Date.parse(info.deliveryEnd))<Date.parse(info.spendEnd);
 const knownMedia=known(corp);
 const referenceTotal=knownMedia==null||monthlyTools==null?null:knownMedia+monthlyTools;
 const toolLabel=v=>marketing.find(x=>x.vendor===v)?.label||nameOf(v);
 const toolMoney=()=>known(range(toolBills),'amount');
 const mediaCash=()=>range(billLines).filter(x=>['meta','google_ads'].includes(x.vendor)&&x.class==='acquisition');
 const companyPaid=()=>known([...mediaCash(),...range(toolBills).map(x=>({usd:x.amount}))]);
 const toolGaps=()=>pendingTools.length?'Unconfirmed recurring amounts · '+pendingTools.map(x=>x.label).join(', ')+'.':'Promotional terms use their current monthly equivalent.';
 const mediaLabel=()=>mtd()?'Media · '+campaignWindow:'Media unavailable for this window';
 function media(p){
 const a=propertyRows(currentAds,p), daily=range(propertyRows(d.ads,p));
 return useSnapshot()?known(a):known(daily)
 }
 function propertyRows(a,p){return !p||p===ALL?a:owned(a,p)}
 const observed=()=>from<info.deliveryStart||to>info.deliveryEnd?'Partial · daily data '+dailyWindow:'Provider reporting days';
 const periodText=()=>useSnapshot()?'Meta · '+campaignWindow:observed();
 const cashRange=()=>range(d.cash.filter(x=>!x.trial)),fees=()=>range(d.cash);
 const latestLaunch=mean(cohort.map(x=>x.usd)),heroAvg=mean(cohort.map(x=>known(filmRows(x.rows)))),reelAvg=perReel(complete);
 const direct=rows=>known(rows.filter(x=>x.w!=='notify'));
 const prior=()=>{const n=(Date.parse(to)-Date.parse(from))/86400000+1;return all.filter(x=>scope(x)&&x.day>=shift(from,-n)&&x.day<from)};
 function overview(){
 let r=match(all),old=prior(),mediaCost=media(property),cost=direct(r),reels=match(unitReels),amt=known(reels);
 const spent=property===ALL&&mtd()?knownMedia:null;
 let h=tiles([['Average launch',money(latestLaunch),cohort.length+' launches with core steps',3],['Average Hero',money(heroAvg),'Included in launch',3],['Finished Reel',money(reelAvg),complete.length+' assets · full history',3],['8 Reels / month',money(burdened*8),'Includes repairs and failures',3]]);
 const review=d.controls.filter(x=>x.scope==='Attribution review'&&x.start_day<=to&&x.end_day>=from);
 if(review.length&&property===ALL)h+=box(head('Awaiting attribution',go('Review evidence →',9))+
 note(review.map(x=>nameOf(x.vendor)+' · '+money(x.usd)).join('  /  ')+'. Excluded from property averages. Provider dates and supporting records are in Reconciliation.','amber'));
 h+=head('Where the money went',go('View cost report →',8));
 h+=tiles([['Property production',money(cost),usdDelta(cost,direct(old)),1],['Property ads',money(mediaCost),periodText(),4],['Corporate ads',money(spent),property!==ALL?'Company only':mediaLabel(),4],['Shared payments',money(property===ALL?known(range(billLines).filter(shared)):null),'Selected company receipts',5]]);
 if(property===ALL){
 h+=termSummary();
 h+=head('Corporate marketing',go('Review subscriptions and credits →',11));
 h+=tiles([['Tool payments',money(toolMoney()),'Selected dates · net of credits',11],['Recurring tools',money(monthlyTools),'Monthly rate reviewed '+toolsDate,11],['Planning subtotal',money(referenceTotal),'Media snapshot + monthly tools',11],['Marketing paid',money(companyPaid()),'Company ad receipts + tools',11]]);
 h+=note('Planning uses company media from '+campaignWindow+' and active monthly rates. Payments are shown separately.','compact');
 }
 h+=grid('Property activity','Property|Launch|Reels|Other work|Production|Ads|Recorded total¹|Unresolved',names.filter(p=>property===ALL||p===property).map(p=>{
 const a=owned(r,p),m=media(p),v=direct(a);
 return [p,money(direct(a.filter(x=>x.phase==='Launch'))),money(known(a.filter(x=>x.w==='social_video'))),money(direct(a.filter(x=>x.phase!=='Launch'&&x.w!=='social_video'))),money(v),money(m),money(v==null&&m==null?null:(v||0)+(m||0)),add(a,'gaps')]}),pick);
 h+=note('¹ Only recorded amounts are summed. A dash means no matching evidence. Company marketing and shared services stay outside property totals.');
 h+=pair(bars('Production by activity',totals(r,x=>x.component).slice(0,6)),bars('Monthly production',totals(all.filter(x=>scope(x)&&x.day<=to),x=>x.day.slice(0,7)).sort()));
 h+=head('Financial health',go('Inspect profitability →',6));
 const c=cashRange().filter(x=>property===ALL||scope(x));
 h+=tiles([['Net subscription cash',money(known(c,'amount')),'After refunds · excludes $1 test',6],['Unresolved prices',fmt(add(r,'gaps'),0),'Property prices only · see reconciliation',9],['Finished in period',reels.length,money(amt)+' in origin costs',3],['Forecast contribution',money(model(plan).net),'Illustrative month 1 · company',7]]);
 return note('Averages use the full reference sample. Date and property filters apply to recorded activity below.','compact')+h;
 }
 function deliveryBreakdown(company=false){
 const prefix='Account display · ';
 const records=d.controls.filter(x=>x.vendor==='zernio'&&x.end_day>=from&&x.start_day<=to);
 const rows=records.filter(x=>x.scope.startsWith(prefix)).map(x=>({...x,name:x.scope.slice(prefix.length)}));
 if(!rows.length)return '';
 const totals=records.filter(x=>['Delivery estimate','Delivery summary'].includes(x.scope));
 const focus=company||property===ALL?rows:owned(rows,property);
 const rollup=company||property===ALL?grid('Zernio · account reconciliation','Period|Source|Account rows|Display adjustment|Net cycle|Check',totals.map(x=>{
 const all=rows.filter(y=>y.start_day===x.start_day&&y.end_day===x.end_day);
 const counts=all.map(y=>Number(/^(\d+) displayed accounts? /.exec(y.basis)?.[1]));
 const count=counts.reduce((a,b)=>a+b,0),delta=x.usd-add(all);
 const within=Number.isFinite(count)&&count>0&&x.usd!=null&&Math.abs(delta)<=.005*count+1e-8;
 return [x.start_day+' – '+x.end_day,x.scope,money(known(all)),within?money(delta):null,money(x.usd),within?'Within display precision':'Review difference']})):'';
 return rollup+grid('Zernio · social delivery by property','Property|From|Through|Provider display|Evidence',focus.map(x=>[x.name,x.start_day,x.end_day,money(x.usd),x.basis]))+
 note('These are full cycles that overlap the selection. Displayed account amounts are rounded. The net bill is the control. The account rows are shown separately until exact allocations are available.');
 }
 function lifecycle(){
 const selected=property===ALL?names:[property];
 let h=note('Launch runs from the go-live day’s onboarding start through publication, including recovery. Earlier experiments stay separate. Select a property to follow it over time.');
 const r=match(all),a=launches.filter(scope);
 h+=grid('Go-live history · all dates','Property|Live date|Prior work|Launch|After launch|All recorded|Scope',a.map(x=>{const e=owned(all,x.name);return [x.name,x.live,money(known(e.filter(v=>v.phase==='Prior'))),money(x.usd),money(known(e.filter(v=>v.phase==='Service'))),money(known(e)),x.eligible?'Core steps present':'Missing motion · excluded from average']}),pick);
 h+=grid('Launch components · all dates',['Component',...selected,'Eligible average'].join('|'),['Hero video',...Object.keys(stage).filter(k=>!film.includes(k)&&launch.some(x=>x.w===k))].map(k=>{
 const f=l=>known(l.rows.filter(x=>k==='Hero video'?film.includes(x.w):x.w===k));
 return [stage[k]||k,...a.map(x=>money(f(x))),money(mean(cohort.map(f).filter(x=>x!=null)))]}));
 h+=note('Hero includes concept, direction, motion, voice, music and assembly. The average for each component uses only properties with a recorded amount. Image analysis uses priced token records. Related request markers are shown separately in Reconciliation.');
 h+=grid('Selected period · production detail','Activity|Stage|Vendor|Service|Quantity|Unit|Records|Unresolved|Cost',by(r,x=>[x.component,x.phase,x.vendor,x.part,x.unit].join('|')).sort((a,b)=>add(b[1])-add(a[1])).map(([,v])=>[v[0].component,v[0].phase,nameOf(v[0].vendor),v[0].part,fmt(add(v,'units')),v[0].unit,add(v,'n'),add(v,'gaps'),money(known(v))]));
 h+=deliveryBreakdown();h+=reelTable();h+=grid('Publishing · selected dates','Property|Network|Format|Posts|Receipts',by(match(d.pub),x=>[x.name,x.platform,x.kind].join('|')).map(([,v])=>[v[0].name,v[0].platform,v[0].kind,add(v,'n'),add(v,'receipts')]));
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
 (detail?grid(detail+' · observations','Property|Date|Recorded|Unresolved rows', (groups.find(x=>x[0]===detail)?.[1]||[]).filter(x=>x.day<=to).map(x=>[x.name,x.day,money(x.usd),x.gaps]),pick):'')+
 grid('Full history · Reel cost bridge','Finished origin runs|Failed or unfinished|Separate repair work|Recorded Reel work|All-in / finished Reel',[[money(add(countJob(complete))),money(add(countJob(reelRows.filter(x=>!x.finished&&!complete.some(y=>y.job===x.job))))),money(add(all.filter(x=>x.w==='social_video'&&x.part==='Repair'))),money(add(all.filter(x=>x.w==='social_video'))),money(burdened)]])+note('Company benchmark across four active properties. Forecast uses the all-in cost. Origin cost excludes unfinished runs and separate repair jobs.')+
 grid('Launch eligibility','Property|Go-live|Cost|Missing prices|Included',launches.filter(x=>scope(x)&&x.day<=to).map(x=>[x.name,x.day,money(x.usd),x.gaps,x.eligible?'Yes · provisional':'No · incomplete core steps']),pick)+
 grid('Reel production by specification','Specification|Finished|Unfinished|Distinct runs|Allocated finished cost|Per finished Reel|Unfinished run cost',by(match(reelRows),x=>x.spec).map(([k,v])=>{let f=v.filter(x=>x.finished),u=v.filter(x=>!x.finished&&!complete.some(a=>a.job===x.job));return [k,f.length,v.length-f.length,distinct(v,'job'),money(known(countJob(f))),money(perReel(f)),money(known(countJob(u)))]}))+
 pair(bars('Reel costs by step',totals(match(all).filter(x=>x.w==='social_video'),x=>x.part)),bars('Tagged recovery and repair',totals(match(all).filter(x=>x.repair),x=>x.component)))+reelTable();
 }
 // Campaign net delivery and payment evidence have separate cutoffs.
 const adVendor={'Meta':'meta','Google Ads':'google_ads'};
 const adjustment=x=>x.label==='Overdelivery adjustment';
 function mediaBridge(rows){
 const bridge=by(rows,x=>x.network).flatMap(([network,a])=>{
 const gross=a.filter(x=>!adjustment(x)),credits=a.filter(adjustment);
 const receipts=billLines.filter(x=>x.vendor===adVendor[network]&&x.class==='acquisition'&&x.day>=info.spendStart&&x.day<=info.spendEnd);
 const cash=known(receipts),net=known(a);
 return [[network,'Gross campaign report',gross.length,money(known(gross)),null,null],
 ...credits.map(x=>[network,x.label,null,money(x.usd),null,null]),
 [network,'Net delivery',null,money(net),money(cash),money(net==null||cash==null?null:net-cash)]];
 });
 return grid('Company media · '+campaignWindow,'Platform|Basis|Campaigns|Spend|Receipts|Net less receipts',bridge)+
 note('Comparisons and forecasts use net delivery after reported adjustments. Receipts are separate settlements in the campaign window. A difference is not an extra expense.');
 }
 function corporateCosts(){
 const selected=range(toolBills);
 const lines=selected.flatMap(b=>b.lines.map(x=>({...x,vendor:b.vendor,day:b.paid,usd:x.cents/100})));
 const creditCodes=new Set(marketing.filter(x=>/^credits?$/i.test(x.kind)).map(x=>x.vendor));
 const payments=v=>selected.filter(x=>x.vendor===v);
 const funding=selected.filter(x=>creditCodes.has(x.vendor)||x.lines.some(y=>y.class==='prepaid'||(y.cents>0&&/extra credits|credit pack|top[- ]?up|recharge/i.test(y.product))));
 const plans=selected.filter(x=>!funding.includes(x));
 return tiles([['Company media',money(mtd()?knownMedia:null),mediaLabel()],['Tool payments',money(toolMoney()),'Net cash · '+from+' to '+to],['Recurring tools',money(monthlyTools),'Monthly rate reviewed '+toolsDate],['Planning subtotal',money(referenceTotal),'Media reference + monthly tools']])+
 note('The selected dates apply to payments. Corporate advertising is available only for '+campaignWindow+'. '+toolGaps(),pendingTools.length?'amber':'compact')+
 head('Paid media by provider',button('Review campaign results →','companyAds'))+
 mediaBridge(corp)+
 grid('Corporate tools · company-wide','Tool|Type|Payments in selection|Documents|Monthly rate reviewed '+toolsDate+'|Evidence',
 marketing.map(t=>{const b=payments(t.vendor);return [t.label,t.kind,money(known(b,'amount')),b.length,money(t.monthly),t.note||'Review funding and billing period']}))+
 grid('Cash paid · '+from+' to '+to,'Type|Documents|Net paid',[
 ['Subscriptions and other purchases',plans.length,money(known(plans,'amount'))],
 ['Credit purchases',funding.length,money(known(funding,'amount'))],
 ['Known tool payments',selected.length,money(toolMoney())],
 ['Corporate media receipts',null,money(known(mediaCash()))],
 ['Total corporate marketing payments',null,money(companyPaid())]])+
 note('Payments use invoice totals after discounts and credits. Credit purchases fund future use. A dash means no confirmed amount. Corporate tools are excluded from property production and shared overhead.')+
 grid('Tool payment lines','Paid|Tool|Product|Treatment|Amount',lines.map(x=>[x.day,toolLabel(x.vendor),x.product,x.class.replaceAll('_',' '),money(x.usd)]),null,'No corporate tool documents in the selected dates.')+
 grid('Forecast baseline · independent of payment dates','Basis|Coverage|USD',[
 ['Corporate media',campaignWindow+' · read '+snapshotTime,money(knownMedia)],
 ['Recurring marketing tools','Monthly rate reviewed '+toolsDate,money(monthlyTools)],
 ['Known planning subtotal','Media plus one month of known plans',money(referenceTotal)]])+
 note('This estimate uses the partial campaign window as a starting budget. No extrapolation, tool payments, top-ups or unconfirmed charges are added. Change the two budgets independently in Forecasting.')+
 head('Acquisition planning',go('Edit advertising and tools →',7))+
 grid('Forecast · '+firstMonth.month,'Media|Marketing tools|Extra acquisition|Acquisition per launch|Company contribution',[[money(plan.marketing),money(plan.tools),money(plan.new*plan.cac),money(model(plan).effective),money(model(plan).net)]]);
 }
 function advertising(){
 const corpMode=adView==='Corporate marketing';
 const nav='<div class="pills">'+['Property ads','Corporate marketing'].map(x=>button(x,'adView',x,x===adView?'active':'sub')).join('')+'</div>';
 if(corpMode){
 const a=corp.filter(x=>network==='All channels'||x.network===network);
 const aligned=info.spendStart==='2026-12-01'&&info.spendEnd===end;
 const s=d.sources.filter(x=>a.some(y=>y.network===x.network));
 return nav+head('Company campaigns',go('Tools, subscriptions and credits →',11))+note('Company media · '+campaignWindow+' · read '+snapshotTime+'. This fixed provider window is independent of property filters.')+
 select('Platform','network',['All channels',...new Set(corp.map(x=>x.network))],network)+tiles([['Acquisition ads',money(known(a)),'Net of provider adjustments'],['Tagged forms',known(s,'forms'),'First-touch attribution'],['Verified signups',known(s,'verified'),'Matched first touch'],['Per verified signup',money(aligned?div(known(a),add(s,'verified')):null),'Directional · small sample']])+
 mediaBridge(a)+
 grid('Corporate marketing · provider spend','Network|Campaign|Spend|Impressions|Clicks|CPC',a.map(x=>[x.network,x.label,money(x.usd),x.impressions,x.clicks,money(div(x.usd,x.clicks))]))+
 grid('Acquisition by platform','Source|Spend|Forms|Per form|Verified|Cost / verified|Paying customers|CAC',d.sources.filter(x=>network==='All channels'||network===x.network).map(x=>{let v=known(ownedNetwork(x.network));return [x.network,money(v),x.forms,money(aligned?div(v,x.forms):null),x.verified,money(aligned?div(v,x.verified):null),null,null]}))+
 note('Signup attempts cover Dec 1, 2026 through '+activityTime+'. Cost per signup is hidden when the campaign dates differ. Intraday rates are provisional.')+
 note('A tagged form is a signup attempt. Source comes from first-touch paid tags or a Google click ID. Unmatched attempts stay separate. A refunded subscription and a $1 test do not establish paying-customer acquisition, lifetime value or payback.');

 }
 const b=currentAds.filter(scope),active=d.budgets.filter(x=>scope(x)&&x.start<=info.spendEnd&&x.stop>info.spendEnd);
 const rows=range(d.ads).filter(scope),v=range(d.visits).filter(scope);
 const choices=(l,k)=>[l,...new Set(rows.map(x=>x[k]))];
 const f=rows.filter(x=>(campaign==='All campaigns'||campaign===x.campaign)&&(placement==='All placements'||placement===x.platform)&&(ad==='All ads'||ad===x.ad));
 const performance=x=>[money(known(x)),known(x,'impressions'),known(x,'clicks'),known(x,'views'),x.some(y=>y.views==null)?'Incomplete':money(div(known(x),add(x,'views')))];
 return nav+note('Budget and campaign snapshot · '+campaignWindow+' · read '+snapshotTime+'. The daily report uses selected dates within '+dailyWindow+'.')+
 tiles([['Active phase budget',money(known(active,'budget')),'Full phase · 30 days'],['Delivered spend',money(known(b)),'Meta · through '+info.spendEnd],['Budget remaining',money(known(b)!=null&&known(active,'budget')!=null?add(active,'budget')-add(b):null),'Active campaigns only'],['Matched sessions',known(v,'visits'),'Selected reporting days']])+
 grid('Campaign budgets · snapshot','Property|Phase|Start|End|Budget|Spent|Remaining|Funding',d.budgets.filter(scope).map(x=>{const z=x.start>info.spendEnd||x.stop<=info.spendEnd?null:known(owned(b,x.name));return[x.name,x.phase,x.start,x.stop,money(x.budget),money(z),money(z==null?null:x.budget-z),'Unconfirmed']}),pick)+
 grid('Bookings funnel · selected daily history','Property|Spend|Tagged sessions|Booking clicks¹|Cost / visit|Cost / intent|Reservations|ROAS',by(rows,name).map(([p,x])=>{const y=owned(v,p);return[p,money(add(x)),known(y,'visits'),known(y,'intents'),money(div(add(x),add(y,'visits'))),money(div(add(x),add(y,'intents'))),null,null]}),pick)+
 note('¹ Distinct paid sessions with a redirected booking or availability click. Session attribution matches the property, campaign and creative. There are no linked reservations in this extract. Ad platform views and tagged website sessions use different definitions.')+
 head('Placement detail')+'<div class="tools">'+select('Campaign','campaign',choices('All campaigns','campaign'),campaign)+select('Placement','placement',choices('All placements','platform'),placement)+select('Advertisement','ad',choices('All ads','ad'),ad)+'</div>'+
 grid('Filtered performance','Group|Spend|Impressions|Link clicks|Landing views|Cost / view',f.length?[['Selection',...performance(f)],...by(f,x=>x.platform).map(([k,x])=>[k,...performance(x)])]:[])+
 note(f.filter(x=>x.views==null).length+' placement rows lack landing views. Cost per view is suppressed for affected groups.')+grid('Daily spend · USD','Day|Property|Campaign|Ad|Placement|Spend|Impressions|Clicks|Views',f.map(x=>[x.day,x.name,x.campaign,x.ad,x.platform,money(x.usd),x.impressions,x.clicks,x.views]))+
 grid('Provider to receipt bridge · '+campaignWindow,'Property|Daily through '+(info.deliveryEnd>info.spendEnd?info.spendEnd:info.deliveryEnd)+'|Window difference|Ads Manager|Receipts|Delivery less receipts',b.map(x=>{let daily=known(owned(d.ads,x.name).filter(y=>y.day>=info.spendStart&&y.day<=info.spendEnd)),cash=known(billLines.filter(l=>l.vendor==='meta'&&l.class==='property_ad'&&l.product===x.name&&l.day>=info.spendStart&&l.day<=info.spendEnd));return [x.name,money(daily),money(daily==null?null:x.usd-daily),money(x.usd),money(cash),money(cash==null?null:x.usd-cash)]}),pick)+
 grid('Promoted creative · phase 1','Property|Reels|Origin runs|Production already counted',by(d.boosts.filter(x=>x.phase===1&&scope(x)),name).map(([k,x])=>[k,distinct(x,'creative'),distinct(x,'job'),money(known(unitReels.filter(y=>x.some(z=>z.creative===y.creative))))]),pick)+
 note('Creative production is already in the Reel ledger. Placement IDs are anonymized. Counts sum reported values only. A missing value is never treated as a confirmed zero.');
 }
 function ownedNetwork(n){return corp.filter(x=>x.network===n)}
 function platform(){
 const l=range(billLines).filter(x=>!toolCodes.has(x.vendor)),z=fees();
 return termReport()+head('Cash paid · '+from+' to '+to)+tiles([['Shared payments',money(known(l.filter(shared))),'Net of linked plan credits'],['Production plans',money(known(l.filter(x=>x.netClass==='production_plan'))),'After plan discounts and credits'],['Credit funding',money(known(l.filter(x=>x.class==='prepaid'))),'Separate from usage'],['Payment fees',money(known(z,'fee')),'Stripe · includes test fees']])+
 head('Shared platform costs',go('Corporate tools and credits →',11))+grid('Company purchases · selected payments','Provider|Product|Treatment|Paid|Amount',l.filter(x=>!['acquisition','property_ad'].includes(x.class)).map(x=>[nameOf(x.vendor),x.product,x.class.replaceAll('_',' '),x.day,money(x.usd)]))+
 grid('Service periods · all documented dates','Provider|Reference|Start|End|Net line|Direct|Shared|Unused|Unassigned',d.cycles.filter(x=>!toolCodes.has(x.vendor)).sort((a,b)=>b.start_day.localeCompare(a.start_day)).map(x=>[nameOf(x.vendor),x.ref,x.start_day,x.end_day,money(x.net),money(x.direct),money(x.shared),money(x.unused),money(x.net-x.direct-x.shared-x.unused)]))+
 note('Cash paid for subscriptions and top-ups is shown separately. A plan and usage covered by that plan cannot both be charged to properties. Hosting tiers and unverified capacity are in Reconciliation.');
 }
 function cashHistory(r,linked){
 let running=0,has=false;
 const months=[...new Set([...r,...linked,...match(d.ads)].map(x=>x.day.slice(0,7)))].sort();
 return months.map(k=>{
 const month=x=>x.day.startsWith(k);
 const c=linked.filter(month),work=direct(r.filter(month)),ad=k===mediaMonth&&useSnapshot()?media(property):known(match(d.ads).filter(month));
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
 note('¹ Optional scenario across '+den+' calendar days since launch in the selected window, split across the portfolio. This is an illustrative cash allocation. Cost of acquisition stays at company level.')+
 grid('Net cash and direct activity over time','Month|Subscription cash|Work|Property media|Processing|Running cash less costs¹',cashHistory(r,linked))+
 note('¹ Subtracts recorded work and media from matched cash accrued in the selection. A running figure appears only once a payment is present. This excludes unmapped costs, shared expenses and corporate advertising.')+
 grid('Stripe activity · company-wide · '+stripeTime,'Date|Assignment|Activity|Cash|Fee',fees().map(x=>[x.day,x.name||(x.trial?'Test payment':'Company'),x.type.replaceAll('_',' '),money(x.amount),money(x.fee)]))+
 note('The $1 test is excluded from subscription cash. The lodging subscription was refunded in full. Standalone fees stay separate. Verified discount schedules, a positive recurring revenue history and linked acquisition data are needed for historical break-even.');
 }
 const copyUnit=add(all.filter(x=>x.w==='social_publication_copy'))/add(all.filter(x=>x.w==='social_publication_copy'),'n');
 const burdened=add(all.filter(x=>x.w==='social_video'))/complete.length;
 
 const firstMonth=monthTerms(1);
 // Apply only the unused part of a plan. Estimate provider shares from the
 // same observed cohort as the editable blended launch and Reel costs.
 const usageShares=by(terms.filter(t=>t.category==='production'),t=>t.vendor).map(([vendor])=>{
  const builds=cohort.flatMap(x=>x.rows).filter(x=>x.vendor===vendor);
  const reels=all.filter(x=>x.w==='social_video'&&x.vendor===vendor);
  return {vendor,launch:div(add(builds),cohort.length)||0,reel:div(add(reels),complete.length)||0};
 });
 function planCosts(p,i,n,newCount){
  const m=monthTerms(i);
  const platform=p.fixed===defaults.fixed?m.platform:p.fixed;
  const tools=p.tools===defaults.tools?m.marketing:p.tools;
  const delivery=p.delivery===defaults.delivery?m.delivery:p.delivery;
  const rate=1+p.ai/100,save=Math.min(p.motion,p.unit)*p.reuse/100;
  const buildScale=div(p.launch,latestLaunch)||0,reelScale=div(p.unit,burdened)||0;
  const grossReel=usageShares.find(x=>x.vendor==='fal')?.reel*reelScale||0;
  const commonScale=grossReel<save?(div(p.unit-save,p.unit-grossReel)||0):1;
  const costs=by(m.lines.filter(t=>t.category==='production'),t=>t.vendor).map(([vendor,lines])=>{
   const s=usageShares.find(x=>x.vendor===vendor);
   const reel=s?(vendor==='fal'?Math.max(0,grossReel-save):s.reel*reelScale*commonScale):0;
   const usage=rate*((s?.launch||0)*buildScale*newCount+reel*p.reels*n);
   const included=add(lines,'allowance'),covered=Math.min(included,usage);
   return {vendor,usage,covered,usd:Math.max(0,add(lines)-covered),minimum:add(lines)};
  });
  return {month:m.month,platform,tools,delivery,costs,capacity:add(costs)};
 }

 const fieldGroups=[
 ['Scale & pricing', [['base','Existing properties',100],['new','New launches / month',5],['churn','Monthly churn %',2],['price','Monthly price $',279],['mix','PMC share %',0],['discount','PMC discount %',15],['owner','Owner discount %',0],['months','Forecast months',12]]],
 ['Content & launch costs', [['launch','Launch per property $',latestLaunch],['reels','Reels / month',8],['unit','Reel incl. repairs $',burdened],['reuse','Additional footage reuse %',0],['motion','Avoidable motion / Reel $',Math.min(reelAvg,add(all.filter(x=>x.w==='social_video'&&x.vendor==='fal'))/complete.length)],['photos','Photo posts / month',8],['photo','Production / photo post $',0],['copy','Copy / post $',copyUnit],['service','Extra delivery & repairs / property $',0],['ai','Change in production rates %',0]]],
 ['Advertising & payments',[['first','Month 1 media $',100],['second','Month 2 media $',50],['ads','Ongoing media / property $',0],['fund','Company-funded share %',100],['marketing','Corporate ads / month $',knownMedia??0],['tools','Marketing tools / month $',cents(firstMonth.marketing)],['fee','Effective processing %',0],['cac','Extra acquisition / new property $',0]]],
 ['Platform & operating expenses',[['fixed','Platform / month $',cents(firstMonth.platform)],['delivery','Current social delivery / month $',cents(firstMonth.delivery)],['variable','Variable overhead / property $',0],['threshold','Capacity increment in properties',100],['step','Cost per extra tier $',0],['staff','Other overhead / month $',0],['goal','Target contribution / month $',100000]]]
 ];
 const fields=fieldGroups.flatMap(g=>g[1]),whole=['base','new','months','threshold','reels','photos'];
 const defaults=Object.fromEntries(fields.map(([key,,v])=>[key,+v.toFixed(6)]));
 const presets={Expected:defaults,Conservative:{...defaults,churn:5,ai:20,new:3,owner:10},Optimistic:{...defaults,churn:1,ai:-10,new:10,reuse:25}};
 const bounds=k=>[k==='ai'?-100:['months','threshold'].includes(k)?1:0,k==='months'?60:['churn','discount','mix','owner','reuse','fund','fee'].includes(k)?100:k==='ai'?500:1000000];
 let plan={...defaults};
 const storage='uplift-cost-scenarios-v4';
 const valid=p=>p&&fields.every(([k])=>Number.isFinite(p[k])&&p[k]>=bounds(k)[0]&&p[k]<=bounds(k)[1]&&(!whole.includes(k)||Number.isInteger(p[k])));
 try{saved=JSON.parse(localStorage.getItem(storage)||'[]').filter(x=>typeof x.name==='string'&&valid(x.plan)).slice(0,12)}catch{saved=[]}
 function model(p){
 const churn=p.churn/100,retain=1-churn,rate=1+p.ai/100,fp=p.fund/100;
 const billed=p.price*(1-(p.mix*p.discount+(100-p.mix)*p.owner)/10000);
 const reel=Math.max(0,p.unit-Math.min(p.motion,p.unit)*p.reuse/100)*rate;
 const content=p.reels*reel+(p.photos*p.photo+(p.photos+p.reels)*p.copy)*rate+p.service;
 const existing=billed*(1-p.fee/100)-content-p.ads*fp-p.variable;
 const overheadAt=n=>p.staff+p.step*Math.max(0,Math.ceil(n/p.threshold)-1)+n*p.variable;
 const matureNet=n=>{
  const c=planCosts(p,1,n,0);
  return n*existing-p.marketing-c.tools-c.platform-c.delivery-c.capacity-p.staff-p.step*Math.max(0,Math.ceil(n/p.threshold)-1);
 };
 const months=[];let total=0,n=p.base,prevNew=0;
 for(let i=1;i<=p.months;i++){
 const lost=i===1?0:n*churn;
 n=n-lost+p.new;
 const young=prevNew*retain,established=Math.max(0,n-p.new-young);
 const ads=(p.new*p.first+young*p.second+established*p.ads)*fp;
 const gross=n*billed,servicing=n*content,build=p.new*p.launch*rate,pay=gross*p.fee/100;
 const schedules=planCosts(p,i,n,p.new);
 const direct=servicing+build+ads+pay,over=schedules.platform+overheadAt(n),marketing=p.marketing+p.new*p.cac,tools=schedules.tools;
 const contribution=gross-direct,net=contribution-over-marketing-tools-schedules.capacity-schedules.delivery;
 total+=net;months.push({...schedules,i,n,lost,gross,servicing,build,ads,pay,over,marketing,tools,contribution,net,total});
 prevNew=p.new;
 }
 function threshold(goal){
 // Mature net increases within each tier. Its gain between tier ends
 // falls as allowances saturate. Search tiers first, then properties.
 const width=p.threshold;
 if(existing<=0)return null;
 const peak=k=>matureNet(k*width);
 let lo=1,hi=1;
 while(peak(hi)<goal){
  if(peak(hi+1)<=peak(hi)||hi>1e9/width)return null;
  lo=hi+1;hi*=2;
  if(peak(hi)<goal&&peak(hi+1)<=peak(hi)){
   let l=lo,r=hi;
   while(l<r){const k=Math.floor((l+r)/2);if(peak(k+1)>peak(k))l=k+1;else r=k}
   hi=l;if(peak(hi)<goal)return null;
  }
 }
 while(lo<hi){const k=Math.floor((lo+hi)/2);if(peak(k)>=goal)hi=k;else lo=k+1}
 lo=(hi-1)*width+1;hi*=width;
 while(lo<hi){const k=Math.floor((lo+hi)/2);if(matureNet(k)>=goal)hi=k;else lo=k+1}
 return lo;
 }
 const effective=p.new?(p.marketing+months[0].tools)/p.new+p.cac:null;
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
 if(!schedule.length)return termWarning();
 return head('Plan budget · next full month',go('Review plan details →',5))+
 tiles([['Plans · '+firstMonth.month,money(add(firstMonth.lines)),'Before scenario edits'],['Shared platform',money(firstMonth.platform),'Including prepaid terms'],['Production + delivery',money(firstMonth.production+firstMonth.delivery),'Before included usage offsets'],['Corporate tools',money(firstMonth.marketing),'Changes weighted by days active']])+
 termWarning()+note('Month 1 starts '+firstMonth.month+'. The media budget starts from '+campaignWindow+'. Changing a plan amount holds that category flat. Reset restores scheduled renewals. Saved scenarios use the revised model. Earlier cash-based scenarios stay on this device separately.')+menus()+editor()+scenarioControl()+'<div id="results">'+results()+'</div>';
 }
 function projection(m){
 if(m.length<2)return '';
 const lo=Math.min(0,...m.map(x=>x.net)),hi=Math.max(1,...m.map(x=>x.gross));
 const y=n=>151-(n-lo)/(hi-lo)*136;
 const line=(k,color)=>'<polyline stroke="'+color+'" stroke-width="3" stroke-linejoin="round" fill="none" points="'+m.map((x,i)=>[12+696*i/(m.length-1),y(x[k])].join(',')).join(' ')+'"/>';
 return box(head('Projected revenue and contribution')+'<svg viewBox="0 0 720 180" role="img" aria-label="Monthly revenue in navy and contribution in teal. Exact amounts in the following table."><line x1="12" x2="708" y1="'+y(0)+'" y2="'+y(0)+'" stroke="#9cafb2"/>'+line('gross','#18384f')+line('net','#00866e')+'<text x="12" y="174" fill="#526b7b" font-size="12">Month 1</text><text x="708" text-anchor="end" y="174" fill="#526b7b" font-size="12">Month '+m.length+'</text></svg>'+note('Final month · navy revenue '+money(m.at(-1).gross)+' · teal contribution '+money(m.at(-1).net)));
 }
 function results(){
 csv=[['Forecast · USD',scenario,'Source edition',d.edition],...provenance,...fields.map(([k,l])=>[l,plan[k]]),[]];
 const m=model(plan),mm=m.months;
 csv.push(['Plan schedule', 'Component','Effective','Amount','Duration','Unit','Review date','Evidence'],...terms.map(t=>[nameOf(t.vendor),t.component,t.starts,t.amount,t.duration,t.unit,t.review_on,t.evidence]),[]);
 let h=tiles([['Month 1 revenue',money(m.gross),fmt(m.n,0)+' paying properties'],['Operating contribution',money(m.net),pct(div(m.net,m.gross))+' of revenue'],['Break-even',fmt(m.breakEven,0),'Mature properties · no launches'],['Target size',fmt(m.target,0),money(plan.goal)+' / month']]);
 const missing=['photo','service','fee','staff','variable','step','marketing','tools','fixed','delivery'].filter(k=>!plan[k]).map(k=>fields.find(f=>f[0]===k)[1].replace(/ [\$%]$/,''));
 if(missing.length)h+=note('Zero assumptions still in this model · '+missing.join(', ')+'. Add your costs before relying on contribution.','amber');
 h+=tiles([['Mature property',money(m.existing),'After variable costs / month'],['Reel after reuse',money(m.reel),'Per finished output'],['Acquisition per launch',money(m.effective),'(Media + tools) ÷ new + extra'],['Expected payback',m.payback?m.payback+' mo':'—','Survival weighted · 120 mo limit']]);
 h+=grid('Monthly plan budget · current scenario','Month|Platform|Production plans|Delivery|Marketing tools|Total plans|Already in production|Additional operating costs',mm.map(x=>{
  const plans=x.platform+add(x.costs,'minimum')+x.delivery+x.tools;
  return [x.month,...[x.platform,add(x.costs,'minimum'),x.delivery,x.tools,plans,add(x.costs,'covered'),plans-add(x.costs,'covered')].map(money)]
 }));
 h+=grid('Month 1 cost bridge','Production|Launches|Property ads|Payment fees|Direct contribution|Company ads + CAC|Marketing tools|Platform and staff|Delivery|Plan remainder|Net contribution',[[m.servicing,m.build,m.ads,m.pay,m.contribution,m.marketing,m.tools,m.over,m.delivery,m.capacity,m.net].map(money)]);
 h+=grid('Production subscriptions · month 1','Provider|Plan|In builds and Reels|Covered by plan|Added to forecast',m.costs.map(c=>[nameOf(c.vendor),...[c.minimum,c.usage,c.covered,c.usd].map(money)]));
 h+=note('Added cost equals the plan minimum less covered production. Usage follows the measured vendor mix for launches and Reels. Reuse reduces motion first. Unused credits may roll over. Top-ups are funding. Adjust social delivery as connections grow.');
 h+=projection(mm);
 h+=grid('Monthly projection · '+scenario,'Month|Active|Churned|Revenue|Builds|Content|Property ads|Fees|Company ads + CAC|Marketing tools|Platform and staff|Delivery|Plan remainder|Contribution|Cumulative',mm.map(x=>[x.month,fmt(x.n,1),fmt(x.lost,1),...[x.gross,x.build,x.servicing,x.ads,x.pay,x.marketing,x.tools,x.over,x.delivery,x.capacity,x.net,x.total].map(money)]));
 h+=grid('Scale comparison · mature portfolio','Properties|Monthly revenue|Annualized|Servicing|Property media|Corporate ads|Marketing tools|Platform + staff|Delivery|Plan remainder|Processing|Net / month|Margin',[100,500,1000,5000].map(base=>{const x=model({...plan,base,new:0,months:1});return [fmt(base,0),...[x.gross,x.gross*12,x.servicing,x.ads,x.marketing,x.tools,x.over,x.delivery,x.capacity,x.pay,x.net].map(money),pct(div(x.net,x.gross))]}));
 h+=grid('Compare plans','Scenario|Horizon|Price after discounts|Month 1 revenue|Month 1 contribution|Horizon total|Mature break-even', [{name:'Current inputs',plan},...Object.entries(presets).map(([name,plan])=>({name,plan})),...saved].map(x=>{let a=model(x.plan);return [x.name,x.plan.months,money(a.billed),money(a.gross),money(a.net),money(a.total),fmt(a.breakEven,0)]}));
 return h+note('Month 1 starts with established properties plus new launches. Churn applies from month 2. New cohorts use first and second month ad budgets before ongoing media. Reuse reduces the avoidable motion portion only. Break-even excludes growth and churn. Dashes indicate an unavailable or unreachable result. Saved scenarios stay on this device.');
 }
 function reports(){
 const a=match(all);
 const r=range(d.ads).filter(scope);
 const months=new Set([...a,...r].map(x=>x.day.slice(0,7)));
 if(useSnapshot()&&propertyRows(currentAds,property).length)months.add(mediaMonth);
 const report=[...months].sort().map(k=>{const v=a.filter(x=>x.day.startsWith(k)),m=r.filter(x=>x.day.startsWith(k));
 return [k,money(known(v.filter(x=>x.phase==='Launch'))),money(known(v.filter(x=>x.phase==='Prior'))),money(known(v.filter(x=>x.phase==='Service'))),money(direct(v)),money(k===mediaMonth&&useSnapshot()?media(property):known(m)),add(v,'n'),add(v,'gaps')]});
 return (property===ALL?termReport()+grid('Corporate marketing · separate from property work','Category|Period|USD',[
 ['Net company ads in selection',mediaLabel(),money(mtd()?knownMedia:null)],
 ['Tool payments including credits',from+' to '+to,money(toolMoney())],
 ['Corporate ad payments',from+' to '+to,money(known(mediaCash()))],['Corporate marketing payments',from+' to '+to,money(companyPaid())],
 ['Monthly recurring tool baseline','Reviewed '+toolsDate,money(monthlyTools)],
 ['Known planning subtotal',campaignWindow+' media + one month of tools',money(referenceTotal)]])+
 mediaBridge(corp)+
 grid('Corporate tools · payment and planning detail','Name|Type|Net paid in selection|Monthly rate|Evidence',marketing.map(x=>[x.label,x.kind,money(known(range(toolBills).filter(b=>b.vendor===x.vendor),'amount')),money(x.monthly),x.note])):'')+
 deliveryBreakdown()+
 grid('Monthly cost history','Month|Launch|Prior work|Service|Production|Property media|Events|Unresolved',report)+
 grid('Workflow costs','Workflow|Provider|Service|Units|Measure|Recorded USD|Unresolved',by(a,x=>[x.w,x.vendor,x.part,x.unit].join('|')).sort((a,b)=>add(b[1])-add(a[1])).map(([,v])=>[v[0].w,nameOf(v[0].vendor),v[0].part,fmt(add(v,'units')),v[0].unit,known(v)?.toFixed(8),add(v,'gaps')]))+
 grid('Daily property ledger','Day|Property|Stage|Workflow|Provider|Part|Recovery tag|Units|Measure|Events|Unresolved|USD|Source USD|Adjustment|Classification',a.map(x=>[x.day,x.name,x.phase,x.w,x.vendor,x.part,x.repair?'Yes':'',x.units,x.unit,x.n,x.gaps,x.usd,x.sourceUsd??x.usd,x.adjustment,x.classification]),pick);
 }
 function checks(c){
 const labels={request_marker:'Request record in a completed run with priced tokens',platform_probe:'Platform delivery check',platform_alert:'Included platform notification',platform_storage:'Platform storage activity',failed_read:'Failed object read',failed_upscale:'Rate-limited resize',rejected_clip:'Rejected clip'};
 const exact=x=>x==null?null:'$'+fmt(x,3);
 const priced=c.filter(x=>x.sourceUsd!=null),unpriced=c.filter(x=>x.unpriced);
 const balances=d.controls.filter(x=>x.scope==='Outstanding balance'&&x.start_day===info.spendStart&&x.end_day===info.spendEnd&&Date.parse(x.checked_at)===Date.parse(info.readTime));
 const pending=d.controls.filter(x=>['Attribution review','Unallocated clips'].includes(x.scope)&&x.end_day>=from&&x.start_day<=to);
 return (pending.length?grid('Account activity awaiting attribution','Provider|Through|Type|Amount|Evidence',pending.map(x=>[nameOf(x.vendor),x.end_day,x.scope,x.usd!=null&&Math.abs(x.usd*100-Math.round(x.usd*100))>.000001?exact(x.usd):money(x.usd),x.basis])):'')+
 grid('Advertising balances · '+campaignWindow,'Provider|Corporate|Property|Net spend|Paid|Balance|Difference',by(d.campaigns,x=>x.network).map(([network,rows])=>{
 const v=adVendor[network],balance=balances.find(x=>x.vendor===v)?.usd;
 const paid=known(billLines.filter(x=>x.day>=info.spendStart&&x.day<=info.spendEnd&&x.vendor===v&&['acquisition','property_ad'].includes(x.class)));
 const diff=balance==null||paid==null?null:Math.round((add(rows)-paid-balance)*100)/100;
 return [network,money(known(rows.filter(x=>!x.name))),money(known(rows.filter(x=>x.name))),money(known(rows)),money(paid),money(balance),diff==null?'Awaiting statement':money(diff)]}))+
 note('Net spend already includes outstanding balances. Payments settle that spend. A later campaign reading needs its own provider balance.')+
 (priced.length?grid('Reviewed production costs','Property|Activity|Provider|Events|Original units|Reviewed units|Measure|Original|Change|Revised',by(priced,x=>[x.name,x.component,x.vendor,x.unit].join('|')).map(([,r])=>[r[0].name,r[0].component,nameOf(r[0].vendor),add(r,'n'),add(r,'sourceUnits'),add(r,'units'),r[0].unit,exact(add(r,'sourceUsd')),exact(add(r,'adjustment')),exact(add(r))]))+
 note('Change in property costs for these dates · '+exact(add(priced,'adjustment'))+'. Reviewed amounts flow into averages and forecasts. Resize credits use output dimensions at the plan rate. Motion uses provider billed seconds. These changes do not create payments.'):'')+
 (unpriced.length?grid('Records without a separate price','Provider|Classification|Records|Unresolved',by(unpriced,x=>[x.vendor,x.classification].join('|')).map(([,r])=>[nameOf(r[0].vendor),labels[r[0].classification]||'Review needed',add(r,'unpriced'),add(r,'gaps')]))+
 note(fmt(add(unpriced,'unpriced'),0)+' records lack a separate price. Classified records stay visible without an additional charge. A completed image run does not establish a separate bill for each request marker. Provider attribution is reviewed separately.'):'');
 }
 function reconcile(){
 const bills=d.bills.filter(x=>inside(x,'paid')),lines=range(billLines),c=range(all);
 const linesFor=(v,k)=>known(lines.filter(x=>x.vendor===v&&x.class===k));
 const vnames=[...new Set([...d.vendors.map(x=>x.code),...d.entries.map(x=>x.vendor),...toolCodes])];
 return tiles([['Payment evidence',money(known(bills,'amount')),bills.length+' selected documents'],['Property ad receipts',money(linesFor('meta','property_ad')),'By payment date'],['Corporate Meta receipts',money(linesFor('meta','acquisition')),'Partial settlements'],['Unresolved prices',fmt(add(c,'gaps'),0),'Property event classification only']])+
 checks(c)+mediaBridge(corp)+
 grid('Historical ad controls','Property|From|Through|Daily placements|Reported control|Ad count|Difference|Receipts in selection',by(d.audit,x=>x.property).map(([p,x])=>{let daily=known(owned(d.ads,p).filter(a=>a.day>=x[0].first_day&&a.day<=x[0].last_day));return [p,x[0].first_day,x[0].last_day,money(daily),money(known(x,'control')),x.length,money(daily==null||known(x,'control')==null?null:daily-add(x,'control')),money(known(lines.filter(l=>l.vendor==='meta'&&l.class==='property_ad'&&l.product===p)))]}))+
 note('Provider totals cover complete days. Receipt cutoffs and calendar days differ. Compare the columns separately. Do not add the two measures.')+
 deliveryBreakdown(true)+
 (c.some(x=>x.gaps)?grid('Unresolved property prices','Provider|Workflow|Measure|Unresolved|Next check',by(c.filter(x=>x.gaps),x=>[x.vendor,x.w,x.unit].join('|')).map(([,r])=>[nameOf(r[0].vendor),r[0].component,r[0].unit,add(r,'gaps'),({anthropic:'Match request attempts to priced token responses',cloudflare:'Check included delivery verification',resend:'Check included sends',fal:'Match provider task and charged seconds',claid:'Check consumed image credits',cloudflare_r2:'Verify billable object operations'})[r[0].vendor]||'Review provider statement']))+
 note('Only unresolved property entries are listed above.'): '')+
 grid('Payment register','Paid|Vendor|Reference|Source|Revision|Amount|Lines',bills.map(b=>[b.paid,toolLabel(b.vendor),b.ref,b.evidence,b.revision,money(b.amount),add(b.lines,'cents')===Math.round(b.amount*100)?'Balanced':'Mismatch']))+
 grid('Vendor coverage','Provider|Category|Property ledger|Unresolved|Payments|Basis|Evidence',vnames.map(x=>{let v=d.vendors.find(y=>y.code===x),r=c.filter(y=>y.vendor===x),b=bills.filter(y=>y.vendor===x);const tool=marketing.find(t=>t.vendor===x);return [toolLabel(x),tool?'Corporate marketing':v?.bucket,money(known(r)),add(r,'gaps'),money(known(b,'amount')),tool?.note||v?.basis,b.length?'Payment evidence':d.controls.some(y=>y.vendor===x)?'Provider check':r.length?'Usage only':'Unverified']}))+
 grid('Provider checks · independent of billed amounts','Provider|From|Through|Scope|Basis|USD|Checked',d.controls.filter(x=>x.end_day>=from&&x.start_day<=to&&!x.scope.startsWith('Account display · ')).map(x=>[nameOf(x.vendor),x.start_day,x.end_day,x.scope,x.basis,x.usd!=null&&Math.abs(x.usd*100-Math.round(x.usd*100))>.000001?'$'+fmt(x.usd,Math.min(8,(String(x.usd).split('.')[1]||'').length)):money(x.usd),x.checked_at.slice(0,10)]));
 }
 function settings(){
 return head('Model assumptions',go('Edit forecast →',7))+grid('Planning inputs','Assumption|Baseline|Current',fields.map(([k,label])=>[label,defaults[k],plan[k]]))+
 box(head('How to read these numbers')+
 note('Recorded amounts come from metered requests priced at available rates. Unpriced events are excluded from dollar sums and reported separately. Charges, credit funding and provider delivery are separate measures.')+
 note('Illustrative inputs include 100 existing paying properties, five new properties per month, 2% churn and $279 list price. Corporate ads use '+campaignWindow+' without extrapolation. Operating assumptions use the next full month of subscription coverage, reviewed '+toolsDate+'.')+
 note('Expenses use measured production costs. Absolute creation windows run from the launch-day build start to go-live. Component prices include recoveries in that window. An older build lacks motion evidence. An external sync reads aggregate activity. Campaigns, receipts and Stripe each retain their own evidence dates.')+
 note('Financial data is private. Scenario inputs save locally on this browser only. Use Export CSV to preserve assumptions and results.'))+
 grid('Source windows','Source|Coverage|Treatment',[
 ['Production activity',start+' to '+end+' · '+activityTime,d.props.length+' active properties · private extract'],
 ['Meta and Google Ads',campaignWindow+' · '+snapshotTime,'Net campaign spend after provider adjustments'],
 ['Placement metrics',dailyWindow,'Full provider days, independent of the campaign snapshot'],
 ['Corporate tools','Reviewed '+toolsDate,'Monthly equivalent of confirmed plans'],
 ['Stripe',start+' to '+stripeTime,'Balance transactions, fees and refunds'],
 ['Invoices and receipts','Selected periods','Payment evidence and credits'],
 ['Reference edition',d.edition,'Separate from operational Test jobs']]);
 }
 const screens=[overview,lifecycle,portfolios,production,advertising,platform,profit,forecast,reports,reconcile,settings,corporateCosts];
 function draw(){
 const filters=![7,10].includes(page)&&!(page===4&&adView==='Corporate marketing');
 const filterProp=[0,1,3,4,6,8].includes(page)&&filters;
 csv=[['UpliftStays · Test',pages[page],d.edition,filters?from:'',filters?to:'',filterProp?property:'Company-wide'],...provenance];
 const tools=filters?'<div class="tools">'+select('Period','window',[monthLabel,'Last 30 days','Last 90 days','Previous month','Full history','Custom'],period)+
 '<label>From<input type="date" id="from" min="'+start+'" max="'+end+'" value="'+from+'"></label><label>Through<input type="date" id="to" min="'+start+'" max="'+end+'" value="'+to+'"></label>'+
 (filterProp?select('Property','pselect',[ALL,...names],property):'')+button('Reset','reset','','sub')+'</div>':'';
 const scroll=root.querySelector('nav')?.scrollLeft||0;
 root.innerHTML='<div class="shell"><aside><div class="brand">Financial reporting</div><nav aria-label="Financial reports">'+[0,1,2,3,4,11,5,6,7,8,9,10].map(i=>'<button data-go="page" data-val="'+i+'" aria-pressed="'+(i===page)+'"><i aria-hidden="true">'+icons[i]+'</i>'+esc(pages[i])+'</button>').join('')+'</nav><div class="stamp">Private review<br>USD · Eastern time</div></aside><article><div class="top"><div><h1>'+pages[page]+'</h1><p>Test · production through '+esc(activityTime)+' · campaigns through '+esc(info.spendEnd)+' (read '+esc(snapshotTime)+') · daily property ads through '+esc(info.deliveryEnd)+' · Stripe as of '+esc(stripeTime)+'</p></div>'+button('Export CSV','csv','','active')+'</div>'+tools+'<div id="output">'+(Date.now()-Date.parse(info.cutoff)>36*3600000?note('Activity is over 36 hours old. Check the latest successful sync before making decisions.','amber'):'')+(staleCampaign&&[0,2,4,6,7,8,9,10,11].includes(page)?note(staleCampaign,'amber'):'')+screens[page]()+'</div></article></div>';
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
 if(k==='companyAds'){page=4;adView='Corporate marketing';resetAds()}
 if(k==='property'){page=1;property=v;resetAds()}
 if(k==='reset'){property=ALL;period=monthLabel;from=monthStart;to=end;resetAds()}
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
 if(k==='page'||k==='property'||k==='companyAds'){window.scrollTo(0,0);let nav=root.querySelector('nav');if(nav.scrollWidth>nav.clientWidth)nav.scrollLeft=nav.querySelector('[aria-pressed=true]').offsetLeft-25}
 if(k==='detail'&&detail)Array.from(root.querySelectorAll('h2')).find(x=>x.textContent.endsWith('observations'))?.scrollIntoView({block:'center'});
 };
 root.onchange=e=>{
 let id=e.target.id,v=e.target.value;
 if(id==='window'){
 period=v;to=end;
 if(v==='Last 30 days')from=shift(to,-29);
 if(v==='Last 90 days')from=shift(to,-89);
 if(v==='Full history')from=start;
 if(v==='Previous month'){to=shift(monthStart,-1);from=to.slice(0,8)+'01'}
 if(v===monthLabel)from=monthStart;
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
