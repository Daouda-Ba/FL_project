import base64
import numpy as np

def pack_weights(W: np.ndarray) -> str:
    b = W.astype(np.float32).tobytes()
    return base64.b64encode(b).decode("utf-8")

def unpack_weights(s: str, dim: int) -> np.ndarray:
    b = base64.b64decode(s.encode("utf-8"))
    W = np.frombuffer(b, dtype=np.float32).copy()
    if W.shape[0] != dim:
        raise ValueError(f"Bad dim: got {W.shape[0]} expected {dim}")
    return W