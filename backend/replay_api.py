"""Operator mutations require a local bearer credential and use a replay-only role."""
import hmac
import os
import uuid
from datetime import datetime
from typing import Literal

from fastapi import APIRouter, Depends, Header, HTTPException
from pydantic import BaseModel, Field
from backend import replay

router=APIRouter(prefix="/api/v1/replay")


def operator(authorization: str = Header(default="")):
    secret=os.environ.get("OPERATOR_TOKEN","")
    if not secret or not hmac.compare_digest(authorization.encode(), ("Bearer "+secret).encode()):
        raise HTTPException(403,"Operator credential required")


class Selection(BaseModel):
    source: str = Field(min_length=1,max_length=100)
    site: str = Field(min_length=1,max_length=150)
    kind: str = Field(min_length=1,max_length=100)
    start: datetime
    end: datetime
    speed: Literal[1,10,60,120] = 60


@router.post("",status_code=201,dependencies=[Depends(operator)])
def create_session(selection: Selection):
    try:
        with replay.connect() as conn:
            return {"id":replay.create(conn,**selection.model_dump())}
    except ValueError as error:
        raise HTTPException(422,str(error)) from error


@router.post("/{session_id}/{action}",dependencies=[Depends(operator)])
def change_session(session_id: uuid.UUID, action: Literal["start","pause","resume","stop","reset"]):
    try:
        with replay.connect() as conn:
            replay.change(conn,session_id,action)
            return {"id":session_id,"action":action}
    except KeyError as error:
        raise HTTPException(404,"Unknown session") from error
    except ValueError as error:
        raise HTTPException(409,str(error)) from error
