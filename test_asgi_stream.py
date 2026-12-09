import argparse
import uvicorn
from starlette.applications import Starlette
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

async def accounts(request):
    return JSONResponse([])

async def import_csv(request):
    accumulated = 0
    too_large = False
    async for chunk in request.stream():
        if too_large:
            pass
        else:
            accumulated += len(chunk)
            if accumulated > 2097152:
                too_large = True
    if too_large:
        return Response("Payload Too Large", status_code=413, headers={"Connection": "close"})
    return Response("OK", status_code=200)

app = Starlette(routes=[
    Route("/accounts", accounts, methods=["GET"]),
    Route("/import", import_csv, methods=["POST"]),
])

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--port", type=int, default=8000)
    p.add_argument("--db", default="wallet.db")
    args = p.parse_args()
    uvicorn.run(app, host="127.0.0.1", port=args.port, log_level="warning")

