import {createServer} from 'node:http';
import {readFileSync} from 'node:fs';
const {SUPABASE_URL:url,SUPABASE_ANON_KEY:key,APP_TIER,PORT}=process.env;
if (APP_TIER!=='test'||url!=='https://tdquwfrvjzzzhusyatmq.supabase.co'||!key) throw Error('Test target required');
if(!key.startsWith('sb_publishable_') && JSON.parse(Buffer.from(key.split('.')[1]||'', 'base64url')).role!=='anon')throw Error('Public key required');
const routes=new Map([['/','index.html'],['/finance.css','finance.css'],['/economics.js','economics.js'],['/console.js','console.js'],['/styles.css','styles.css']].map(([path,f])=>[path,readFileSync(new URL(f,import.meta.url))]));
createServer((req,res)=>{
 const path=req.url.split('?')[0];
 const types={'/':'text/html','/styles.css':'text/css','/finance.css':'text/css','/economics.js':'text/javascript','/console.js':'text/javascript'};
 res.setHeader('Content-Type',(types[path]||'application/json')+'; charset=utf-8');
 res.setHeader('Cache-Control','private, no-store');
 res.setHeader('X-Content-Type-Options','nosniff');
 res.setHeader('X-Robots-Tag','noindex,nofollow');
 res.setHeader('Referrer-Policy','no-referrer');
 res.setHeader('Content-Security-Policy',"default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self' "+url+"; frame-ancestors 'none'; base-uri 'none'; form-action 'none'");
 if(req.method!=='GET'){res.writeHead(405);return res.end('{}')}
 if(path==='/health')return res.end(JSON.stringify({status:'ok',environment:'Test',revision:process.env.REVISION||'local'}));
 if(path==='/config')return res.end(JSON.stringify({url,key}));
 if(!routes.has(path)){res.writeHead(404);return res.end('{}')}
 res.end(routes.get(path));
}).listen(Number(PORT||8080),'0.0.0.0');
