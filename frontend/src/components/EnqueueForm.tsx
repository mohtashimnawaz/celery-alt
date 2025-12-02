import React, {useEffect, useState} from 'react'
import { fetchTasks, enqueueTask } from '../api'

export default function EnqueueForm(){
  const [tasks, setTasks] = useState<string[]>([])
  const [task, setTask] = useState('')
  const [payload, setPayload] = useState('{}')

  useEffect(()=>{ fetchTasks().then((t:any)=> setTasks(t || [])) },[])

  return (
    <div>
      <h2>Enqueue Task</h2>
      <div>
        <label>Task: </label>
        <select value={task} onChange={e=>setTask(e.target.value)}>
          <option value="">-- select --</option>
          {tasks.map(t=> <option key={t} value={t}>{t}</option>)}
        </select>
      </div>
      <div>
        <label>Payload (JSON):</label>
        <br />
        <textarea value={payload} onChange={e=>setPayload(e.target.value)} rows={6} cols={60} />
      </div>
      <div>
        <button onClick={async ()=>{
          try{
            const p = JSON.parse(payload)
            const res = await enqueueTask(task, p)
            alert(JSON.stringify(res))
          }catch(e){alert('Invalid JSON')}
        }}>Enqueue</button>
      </div>
    </div>
  )
}
