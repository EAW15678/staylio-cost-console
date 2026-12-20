// Synthetic inputs only. Run under Node 24.
const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const js = fs.readFileSync(path.join(__dirname,'../test_console/economics.js'),'utf8');
const context = {window:{}};
vm.runInNewContext(js.replace('return {draw};','return {draw,asOf,monthTerms,model,defaults,planCosts};'),context);
const term = (component,category,amount,extra={})=>({
  vendor:category==='production'?'fal':'example',category,component,starts:'2025-01-01',
  review_on:'2027-01-01',amount,duration:1,unit:'months',usable:0,...extra
});
function load(terms,bills=[]){
 const name='Example', day='2026-12-17';
 const entries=['generate_motion','assemble','observe','enhance','landing_page_version']
 .map(w=>({name,day,w,usd:1,vendor:w==='generate_motion'?'fal':'other',phase:'Launch',n:1}));
 entries.push({name,day,w:'social_video',vendor:'fal',usd:3,n:1},{name,day,w:'social_publication_copy',vendor:'other',usd:0,n:1});
 return context.window.financeConsole({},{
  info:[{start:'2026-09-01',end:day,spendStart:'2026-12-01',spendEnd:day}],terms,bills,
  props:[{name,live:day}],entries,reels:[{name,day,job:1,finished:true,usd:3}],
  vendors:[],campaigns:[],marketing:[],controls:[],cash:[],ads:[],budgets:[],pub:[]
 });
}
test('multiyear and annual terms, monthly installments and unrelated cash',()=>{
 const a=load([term('annual','platform',240,{duration:12}),term('domain','platform',240,{duration:24}),
 term('installment','platform',5)], [{paid:'2026-12-08',vendor:'example',lines:[{cents:90000,class:'platform'}]}]);
 assert.equal(a.defaults.fixed,35);
 assert.equal(a.monthTerms(2).platform,35);
});
test('prorate replacements, carry reviewed rates and respect cancellations',()=>{
 const a=load([term('promo','marketing',56,{unit:'days',duration:56}),
  term('promo','marketing',62,{starts:'2027-01-16',stop_before:'2027-02-01'})]);
 assert.ok(Math.abs(a.monthTerms(1).marketing-(365/12*15+62*16)/31)<1e-7);
 assert.equal(a.monthTerms(2).marketing,0);
 assert.equal(a.model({...a.defaults,tools:8}).months[1].tools,8);
});
test('production plan includes usage once, preserves add-ons and responds to reuse',()=>{
 const a=load([term('plan','production',12,{usable:10})]);
 const p={...a.defaults,base:0,new:0,reels:1};
 assert.equal(a.model(p).capacity,12);
 assert.equal(a.model({...p,base:2}).capacity,6);
 assert.equal(a.model({...p,base:5}).capacity,2);
 assert.equal(a.model({...p,base:5,reuse:100}).capacity,12);
 assert.equal(a.model({...p,new:1}).capacity,8);
});
test('tiered break-even matches a direct portfolio calculation',()=>{
 const a=load([term('plan','production',12,{usable:10}),term('platform','platform',150)]);
 for(const step of [0,12,35,80]){
  const p={...a.defaults,price:12,new:0,reels:1,months:1,threshold:5,step};
  const r=a.model(p);
  const expected=Array.from({length:250},(_,i)=>i+1).find(n=>n*9-150-step*(Math.ceil(n/5)-1)-Math.max(2,12-n*3)>=0);
  assert.equal(r.breakEven,expected??null);
 }
});
