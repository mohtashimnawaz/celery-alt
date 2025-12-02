import React from 'react'
import JobsList from './components/JobsList'
import EnqueueForm from './components/EnqueueForm'
import './index.css'

export default function App(){
  return (
    <div style={{padding:20}}>
      <h1>Celery-Alt Dashboard</h1>
      <EnqueueForm />
      <hr />
      <JobsList />
    </div>
  )
}
