import logging


def configurar(nome: str) -> logging.Logger:
    logging.basicConfig(level=logging.INFO, datefmt="%H:%M:%S",
                        format=f"%(asctime)s [{nome:<11}] %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    return logging.getLogger(nome)
