from fastapi import FastAPI


app = FastAPI(
    title="CryptoStream API",
    description="Cryptocurrency market data and exchange comparison API.",
    version="1.0.0",
)


@app.get("/")
def root():
    return {
        "service": "CryptoStream API",
        "version": "1.0.0",
        "status": "running",
    }


@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": "api",
    }
