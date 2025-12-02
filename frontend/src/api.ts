export const API_BASE = import.meta.env.VITE_API_BASE || 'http://127.0.0.1:3000'

export async function fetchJobs(page=1, per_page=25){
  const res = await fetch(`${API_BASE}/api/jobs?page=${page}&per_page=${per_page}`)
  return res.json()
}

export async function fetchTasks(){
  const res = await fetch(`${API_BASE}/api/tasks`)
  return res.json()
}

export async function enqueueTask(taskName: string, payload: any){
  const res = await fetch(`${API_BASE}/api/tasks/enqueue`, {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({task_name: taskName, payload})
  })
  return res.json()
}
