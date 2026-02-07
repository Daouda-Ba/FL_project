import numpy as np

def sigmoid(z):
    z = np.clip(z, -35, 35)
    return 1.0 / (1.0 + np.exp(-z))

def predict_proba(W: np.ndarray, X: np.ndarray) -> np.ndarray:
    return sigmoid(X @ W)

def train_sgd(W: np.ndarray, X: np.ndarray, y: np.ndarray, lr=0.05, epochs=2, pos_weight=15.0):
    """
    LogReg SGD avec pondération classe positive (fraude rare).
    W: (d,)
    X: (n,d)
    y: (n,) {0,1}
    """
    n = X.shape[0]
    for _ in range(epochs):
        idx = np.random.permutation(n)
        for i in idx:
            xi = X[i]
            yi = y[i]
            pi = sigmoid(xi @ W)
            # gradient BCE pondérée
            w = pos_weight if yi == 1 else 1.0
            grad = w * (pi - yi) * xi
            W -= lr * grad
    return W

def f1_score_from_probs(y_true, p, threshold=0.5):
    y_pred = (p >= threshold).astype(int)
    tp = ((y_pred == 1) & (y_true == 1)).sum()
    fp = ((y_pred == 1) & (y_true == 0)).sum()
    fn = ((y_pred == 0) & (y_true == 1)).sum()
    prec = tp / (tp + fp + 1e-9)
    rec = tp / (tp + fn + 1e-9)
    f1 = 2 * prec * rec / (prec + rec + 1e-9)
    return float(prec), float(rec), float(f1)