import os
import time
from typing import Tuple
from dotenv import load_dotenv
import redis

load_dotenv()

REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))
REDIS_PWD = os.getenv("REDIS_PASSWORD") # opcional

r = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, db=REDIS_DB,
password=REDIS_PWD, decode_responses=True)

def get_balances(src: str, dst: str) -> Tuple[int, int]:
 """Lê saldos atuais (inteiros). Se não existir, considera 0."""
    p = r.pipeline()
    p.get(src)
    p.get(dst)
    a, b = p.execute()
    a = int(a) if a is not None else 0
    b = int(b) if b is not None else 0
    return a, b

def transfer_atomic(src: str, dst: str, amount: int, max_retries: int = 8,
backoff: float = 0.05) -> str:
    """
    Transfere `amount` de `src` para `dst` com atomicidade usando WATCH +
MULTI/EXEC.
    Reexecuta automaticamente em caso de conflito (optimistic locking).
    """
    if amount <= 0:
        return "Valor inválido"
 
    for attempt in range(1, max_retries + 1):
        try:
            with r.pipeline() as pipe:
            # Observa as duas chaves (origem e destino)
            pipe.watch(src, dst)

            # Lê o saldo da origem
            a_balance = pipe.get(src)
            a_balance = int(a_balance) if a_balance is not None else 0
            if a_balance < amount:
                pipe.unwatch()
                return "Saldo insuficiente"
            
            # Abre a transação
            pipe.multi()
            pipe.decrby(src, amount)
            pipe.incrby(dst, amount)

            # Tenta executar
            pipe.execute()
            return "Transferência bem-sucedida"
        
    except redis.WatchError:
        # Alguém alterou src/dst no meio do caminho → tenta de novo
        time.sleep(backoff * attempt)
        continue

    return "Transação abortada após múltiplas tentativas (alta concorrência)"

if __name__ == "__main__":
    SRC = os.getenv("SRC", "account_A")
    DST = os.getenv("DST", "account_B")
    AMT = int(os.getenv("AMOUNT", "30"))
    before = get_balances(SRC, DST)
    print(f"Saldos antes: {SRC}={before[0]} | {DST}={before[1]}")
    result = transfer_atomic(SRC, DST, AMT)
    print("Resultado:", result)
    after = get_balances(SRC, DST)
    print(f"Saldos depois: {SRC}={after[0]} | {DST}={after[1]}")