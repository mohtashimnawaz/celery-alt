import React, {useEffect, useState} from 'react'
import { fetchJobs } from '../api'

export default function JobsList(){
  const [jobs, setJobs] = useState<any[]>([])
  const [page, setPage] = useState(1)
  const [perPage] = useState(10)
  const [totalPages, setTotalPages] = useState<number | null>(null)

  useEffect(()=>{
    fetchJobs(page, perPage).then((j:any)=>{
      setJobs(j.items || j)
      if (j.total_pages) setTotalPages(j.total_pages)
    })
    // subscribe to SSE events
    const es = new EventSource((import.meta.env.VITE_API_BASE || 'http://127.0.0.1:3000') + '/api/events');
    es.onmessage = (e) => {
      try{
        const job = JSON.parse(e.data);
        setJobs(prev => [job, ...prev]);
      }catch(e){/* ignore */}
    }
    es.onerror = () => { es.close(); }
    return () => es.close();
  },[page])

  function prev(){ if(page>1) setPage(p=>p-1)}
  function next(){ if(!totalPages || page<totalPages) setPage(p=>p+1)}

  return (
    <div>
      <h2>Recent Jobs</h2>
      <div className="flex items-center gap-2 mb-2">
        <button className="px-3 py-1 bg-gray-200 rounded" onClick={prev}>Prev</button>
        <div>Page {page}{totalPages?` / ${totalPages}`:''}</div>
        <button className="px-3 py-1 bg-gray-200 rounded" onClick={next}>Next</button>
      </div>
      <table style={{width:'100%', borderCollapse:'collapse'}}>
        <thead>
          <tr><th>ID</th><th>Name</th><th>Attempts</th></tr>
        </thead>
        <tbody>
          {jobs.map(j=> (
            <tr key={j.id}>
              <td><button className="text-blue-600 underline" onClick={async ()=>{
                const res = await fetch(`/api/jobs/${j.id}`);
                const data = await res.json();
                alert(JSON.stringify(data, null, 2));
              }}>{j.id}</button></td>
              <td>{j.name}</td>
              <td>{j.attempts}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
