import os
import json
from typing import List, Optional
from datetime import datetime
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException, Depends
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel
from sqlalchemy import create_engine, Column, Integer, String, ForeignKey
from sqlalchemy.orm import declarative_base, sessionmaker, Session

# Database Setup (SQLite locally, PostgreSQL ready via DATABASE_URL)
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./project_manager.db")
if DATABASE_URL.startswith("postgres://"):
    DATABASE_URL = DATABASE_URL.replace("postgres://", "postgresql://", 1)

connect_args = {"check_same_thread": False} if "sqlite" in DATABASE_URL else {}
engine = create_engine(DATABASE_URL, connect_args=connect_args)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

# --- Database Models ---
class ProjectDB(Base):
    __tablename__ = "projects"
    id = Column(Integer, primary_key=True, index=True)
    name = Column(String, index=True)
    description = Column(String, default="")

class MemberDB(Base):
    __tablename__ = "members"
    id = Column(Integer, primary_key=True, index=True)
    project_id = Column(Integer, ForeignKey("projects.id"))
    name = Column(String)
    email = Column(String)
    role = Column(String, default="Member")

class TaskDB(Base):
    __tablename__ = "tasks"
    id = Column(Integer, primary_key=True, index=True)
    project_id = Column(Integer, ForeignKey("projects.id"))
    title = Column(String)
    status = Column(String, default="To Do")       # To Do, In Progress, Done
    priority = Column(String, default="Medium")  # Low, Medium, High
    deadline = Column(String, default="")
    assignee = Column(String, default="Unassigned")

Base.metadata.create_all(bind=engine)

# --- Pydantic Schemas ---
class ProjectCreate(BaseModel):
    name: str
    description: Optional[str] = ""

class MemberInvite(BaseModel):
    project_id: int
    name: str
    email: str
    role: Optional[str] = "Developer"

class TaskCreate(BaseModel):
    project_id: int
    title: str
    priority: Optional[str] = "Medium"
    deadline: Optional[str] = ""
    assignee: Optional[str] = "Unassigned"

class TaskUpdate(BaseModel):
    status: Optional[str] = None
    assignee: Optional[str] = None
    priority: Optional[str] = None

# --- WebSocket Connection Manager (Real-Time Updates & Notifications) ---
class ConnectionManager:
    def __init__(self):
        self.active_connections: List[WebSocket] = []

    async def connect(self, websocket: WebSocket):
        await websocket.accept()
        self.active_connections.append(websocket)

    def disconnect(self, websocket: WebSocket):
        if websocket in self.active_connections:
            self.active_connections.remove(websocket)

    async def broadcast(self, event_type: str, message: str, project_id: int):
        payload = json.dumps({
            "type": event_type,
            "message": message,
            "project_id": project_id,
            "timestamp": datetime.now().strftime("%I:%M %p")
        })
        for connection in list(self.active_connections):
            try:
                await connection.send_text(payload)
            except Exception:
                self.disconnect(connection)

manager = ConnectionManager()

# --- FastAPI App ---
app = FastAPI(title="Collaborative Project Management Tool")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

# Serve Frontend directly from root URL
@app.get("/")
def serve_frontend():
    frontend_path = os.path.join(os.path.dirname(__file__), "..", "index.html")
    if os.path.exists(frontend_path):
        return FileResponse(frontend_path)
    return {"message": "API is running! Place index.html in the root folder."}

# WebSocket Endpoint
@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await manager.connect(websocket)
    try:
        while True:
            await websocket.receive_text()
    except WebSocketDisconnect:
        manager.disconnect(websocket)

# --- Projects API ---
@app.get("/projects")
def get_projects(db: Session = Depends(get_db)):
    projects = db.query(ProjectDB).all()
    if not projects:
        demo = ProjectDB(name="Website Redesign Launch", description="Q1 Sprint & UI Migration")
        db.add(demo)
        db.commit()
        db.refresh(demo)
        db.add(MemberDB(project_id=demo.id, name="Aman Kumar", email="aman@team.com", role="Project Lead"))
        db.add(TaskDB(project_id=demo.id, title="Design Kanban Architecture", status="Done", priority="High", deadline="2026-12-28", assignee="Aman Kumar"))
        db.add(TaskDB(project_id=demo.id, title="Setup WebSocket Notifications", status="In Progress", priority="High", deadline="2026-12-30", assignee="Aman Kumar"))
        db.commit()
        projects = db.query(ProjectDB).all()
    return projects

@app.post("/projects")
async def create_project(project: ProjectCreate, db: Session = Depends(get_db)):
    new_proj = ProjectDB(name=project.name, description=project.description)
    db.add(new_proj)
    db.commit()
    db.refresh(new_proj)
    await manager.broadcast("PROJECT_CREATED", f"New project '{new_proj.name}' created!", new_proj.id)
    return new_proj

# --- Team Members API ---
@app.get("/projects/{project_id}/members")
def get_members(project_id: int, db: Session = Depends(get_db)):
    return db.query(MemberDB).filter(MemberDB.project_id == project_id).all()

@app.post("/members/invite")
async def invite_member(member: MemberInvite, db: Session = Depends(get_db)):
    new_member = MemberDB(**member.model_dump())
    db.add(new_member)
    db.commit()
    db.refresh(new_member)
    await manager.broadcast("MEMBER_INVITED", f"{new_member.name} ({new_member.email}) joined the project!", member.project_id)
    return new_member

# --- Tasks & Kanban API ---
@app.get("/projects/{project_id}/tasks")
def get_tasks(project_id: int, db: Session = Depends(get_db)):
    return db.query(TaskDB).filter(TaskDB.project_id == project_id).all()

@app.post("/tasks")
async def create_task(task: TaskCreate, db: Session = Depends(get_db)):
    new_task = TaskDB(**task.model_dump())
    db.add(new_task)
    db.commit()
    db.refresh(new_task)
    await manager.broadcast("TASK_CREATED", f"Task '{new_task.title}' assigned to {new_task.assignee}", task.project_id)
    return new_task

@app.patch("/tasks/{task_id}")
async def update_task(task_id: int, updates: TaskUpdate, db: Session = Depends(get_db)):
    task = db.query(TaskDB).filter(TaskDB.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    
    if updates.status is not None:
        task.status = updates.status
    if updates.assignee is not None:
        task.assignee = updates.assignee
    if updates.priority is not None:
        task.priority = updates.priority
        
    db.commit()
    db.refresh(task)
    await manager.broadcast("TASK_UPDATED", f"Task '{task.title}' moved to {task.status}", task.project_id)
    return task

@app.delete("/tasks/{task_id}")
async def delete_task(task_id: int, db: Session = Depends(get_db)):
    task = db.query(TaskDB).filter(TaskDB.id == task_id).first()
    if not task:
        raise HTTPException(status_code=404, detail="Task not found")
    proj_id = task.project_id
    title = task.title
    db.delete(task)
    db.commit()
    await manager.broadcast("TASK_DELETED", f"Task '{title}' was removed", proj_id)
    return {"message": "Deleted"}
