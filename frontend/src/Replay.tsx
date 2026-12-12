import {useEffect,useState} from 'react'
import {api,date,label} from './types'

type Series={source:string;site:string;kind:string;first:string;last:string;count:number}
type Session={id:string;source:string;site:string;kind:string;status:string;next_seq:number;total:number;generation:number;speed:number;from_time:string;to_time:string}
const actions:Record<string,string[]>={ready:['start','stop'],running:['pause','stop'],paused:['resume','reset','stop'],completed:['reset'],failed:['reset'],stopped:['reset']}
const localDate=(v:string)=>new Date(v).toISOString().slice(0,16)
export default function Replay(){
  const [series,setSeries]=useState<Series[]>([]),[rows,setRows]=useState<Session[]>([]),[index,setIndex]=useState(0)
  const [start,setStart]=useState(''),[end,setEnd]=useState(''),[speed,setSpeed]=useState('120'),[token,setToken]=useState('')
  const [online,setOnline]=useState(false)
  const [error,setError]=useState(''),[busy,setBusy]=useState(false)
  useEffect(()=>{const abort=new AbortController();api<Series[]>('replay/series',abort.signal).then(setSeries).catch(e=>{if(!abort.signal.aborted)setError(String(e))});return()=>abort.abort()},[])
  useEffect(()=>{if(series[index]){setStart(localDate(series[index].first));setEnd(localDate(series[index].last))}},[index,series])
  useEffect(()=>{const abort=new AbortController();const load=()=>Promise.all([api<Session[]>('replay',abort.signal),api<{online:boolean}>('replay/status',abort.signal)]).then(([list,state])=>{setRows(list);setOnline(state.online)}).catch(e=>{if(!abort.signal.aborted)setError(String(e))});void load();const t=setInterval(load,3000);return()=>{clearInterval(t);abort.abort()}},[])
  async function mutate(path:string,body?:unknown){
    setBusy(true);setError('')
    try{
      const r=await fetch('/api/v1/replay'+path,{method:'POST',headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},body:body?JSON.stringify(body):undefined})
      if(!r.ok){const e=await r.json();throw new Error(typeof e.detail==='string'?e.detail:'Invalid replay request')}
      setRows(await api<Session[]>('replay'))
    }catch(e){setError(String(e))}finally{setBusy(false)}
  }
  const s=series[index]
  return <><section><h2>Historical series</h2>{!online&&<p>Replay worker offline. Start it with scripts/start-replay.ps1.</p>}<div className="replay-form"><label>Series <select value={index} onChange={e=>setIndex(+e.target.value)}>{series.map((r,i)=><option key={i} value={i}>{r.site} · {r.source} · {label(r.kind)}</option>)}</select></label>
    <label>From (UTC) <input type="datetime-local" value={start} onChange={e=>setStart(e.target.value)}/></label><label>To (UTC) <input type="datetime-local" value={end} onChange={e=>setEnd(e.target.value)}/></label>
    <label>Speed <select value={speed} onChange={e=>setSpeed(e.target.value)}>{[1,10,60,120].map(x=><option key={x} value={x}>{x}×</option>)}</select></label>
    <label>Operator token <input type="password" autoComplete="off" value={token} onChange={e=>setToken(e.target.value)}/></label>
    <button disabled={busy||!token||!s||!start||!end} onClick={()=>mutate('',{source:s.source,site:s.site,kind:s.kind,start:start+'Z',end:end+'Z',speed:+speed})}>Create session</button></div>
    {error&&<p role="alert">{error}</p>}</section><section><h2>Replay sessions</h2>{rows.length===0?<p>No replay sessions have been created.</p>:<div className="scroll"><table><thead><tr>{['Location and series','Original start (UTC)','Progress','Playback','State','Controls'].map(v=><th key={v}>{v}</th>)}</tr></thead>
    <tbody>{rows.map(r=><tr key={r.id}><td>{r.site} · {label(r.kind)}</td><td>{date(r.from_time)}</td><td>{r.next_seq} / {r.total}</td><td>{r.speed}× · run {r.generation}</td><td>{r.status}</td><td>{(actions[r.status]??[]).map(a=><button key={a} disabled={busy||!token||(!online&&(a==='start'||a==='resume'))} onClick={()=>mutate('/'+r.id+'/'+a)}>{a}</button>)}</td></tr>)}</tbody></table></div>}</section></>
}
