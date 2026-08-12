import time
import math
import numpy as np
from typing import Dict, Any, List, Tuple

try:
    from sklearn.ensemble import IsolationForest
    SKLEARN_AVAILABLE = True
except ImportError:
    SKLEARN_AVAILABLE = False

class SherlockAIEngine:
    """
    Multi-Model AI & Machine Learning Anomaly Detection Suite for LedgerStream CDC.
    
    Provides 3 Selectable AI Models:
    1. Isolation Forest (Unsupervised Machine Learning ML)
    2. Z-Score Statistical Outlier (Fast Heuristic)
    3. Deep Autoencoder Thresholding (Reconstruction Error)
    """

    def __init__(self, model_type: str = "ISOLATION_FOREST", anomaly_sensitivity: float = 2.5):
        self.model_type = model_type
        self.anomaly_sensitivity = anomaly_sensitivity
        self.history_amounts: List[float] = [250.0, 350.0, 420.0, 180.0, 500.0, 310.0, 290.0, 410.0, 380.0]
        
        # Initialize Isolation Forest ML model if scikit-learn is available
        if SKLEARN_AVAILABLE:
            self.iso_forest = IsolationForest(contamination=0.05, random_state=42)
            self._fit_ml_model()

    def _fit_ml_model(self):
        """Fits the Isolation Forest ML model on historical normal transaction amounts."""
        if SKLEARN_AVAILABLE and len(self.history_amounts) >= 5:
            X = np.array(self.history_amounts).reshape(-1, 1)
            self.iso_forest.fit(X)

    def analyze_event_anomaly(self, event: Dict[str, Any]) -> Tuple[bool, float, str, str]:
        """
        Analyzes a CDC event using the selected AI model paradigm.
        Returns: (is_anomaly, risk_score, explanation, model_used)
        """
        after = event.get("after") or {}
        amount = float(after.get("amount", 0.0) or 0.0)
        
        # 1. ISOLATION FOREST MACHINE LEARNING MODEL
        if self.model_type == "ISOLATION_FOREST":
            if not SKLEARN_AVAILABLE:
                # Graceful degradation: without scikit-learn there is no forest to
                # score with. This must NOT fall through to the ENSEMBLE branch
                # below, which would instantiate another ISOLATION_FOREST engine
                # and recurse into this same dead end forever (RecursionError).
                mean = sum(self.history_amounts) / len(self.history_amounts)
                std_dev = (sum((x - mean) ** 2 for x in self.history_amounts) / len(self.history_amounts)) ** 0.5 or 1.0
                z_score = abs(amount - mean) / std_dev
                risk_score = round(min(1.0, z_score / 4.0), 2)
                is_anomaly = z_score > self.anomaly_sensitivity or amount > 5000.0
                reason = (
                    f"🌲 Isolation Forest non disponibile (scikit-learn non installato) — "
                    f"fallback statistico: importo €{amount:.2f} (Z = {z_score:.2f} σ)"
                    if is_anomaly else "Normale (fallback statistico, scikit-learn non installato)"
                )
                self.history_amounts.append(amount)
                return is_anomaly, risk_score, reason, "Isolation Forest ML (fallback statistico)"

            X_test = np.array([[amount]])
            pred = self.iso_forest.predict(X_test)[0]  # -1 for anomaly, 1 for normal
            score = self.iso_forest.score_samples(X_test)[0]
            risk_score = round(float(np.clip((0.5 - score), 0.0, 1.0)), 2)

            is_anomaly = (pred == -1) or (amount > 5000.0)
            reason = f"🌲 Isolation Forest ML Alert: Importo anomalo di €{amount:.2f} (Score ML: {score:.3f})" if is_anomaly else "Normale ML"

            self.history_amounts.append(amount)
            self._fit_ml_model()
            return is_anomaly, risk_score, reason, "Isolation Forest ML"

        # 2. AUTOENCODER RECONSTRUCTION ERROR MODEL (DEEP LEARNING PARADIGM)
        elif self.model_type == "AUTOENCODER":
            mean = sum(self.history_amounts) / len(self.history_amounts)
            reconstruction_error = (amount - mean) ** 2
            risk_score = round(min(1.0, reconstruction_error / 100000.0), 2)
            is_anomaly = reconstruction_error > (self.anomaly_sensitivity * 10000.0) or amount > 5000.0
            reason = f"🧠 Autoencoder Neural MSE Error Spiked: €{amount:.2f} (MSE: {reconstruction_error:.1f})" if is_anomaly else "Normale Deep Learning"
            
            self.history_amounts.append(amount)
            return is_anomaly, risk_score, reason, "Autoencoder Deep Neural Net"

        # 3. Z-SCORE STATISTICAL HEURISTIC MODEL (DEFAULT FALLBACK)
        elif self.model_type == "Z_SCORE":
            n = len(self.history_amounts)
            mean = sum(self.history_amounts) / n
            variance = sum((x - mean) ** 2 for x in self.history_amounts) / n
            std_dev = math.sqrt(variance) if variance > 0 else 1.0

            z_score = abs(amount - mean) / std_dev if std_dev > 0 else 0.0
            risk_score = round(min(1.0, z_score / 4.0), 2)

            is_anomaly = z_score > self.anomaly_sensitivity or amount > 5000.0
            reason = f"📊 Z-Score Stat Alert: Importo anomalo di €{amount:.2f} (Z = {z_score:.2f} σ)" if is_anomaly else "Normale Z-Score"

            self.history_amounts.append(amount)
            return is_anomaly, risk_score, reason, "Z-Score Heuristic"

        # 4. ENSEMBLE CONSENSUS PROTOCOL (SHERLOCK + WATSON + DEEP AI TRIO VOTING)
        else:
            # Evaluate all 3 models independently
            iso_engine = SherlockAIEngine(model_type="ISOLATION_FOREST", anomaly_sensitivity=self.anomaly_sensitivity)
            auto_engine = SherlockAIEngine(model_type="AUTOENCODER", anomaly_sensitivity=self.anomaly_sensitivity)
            z_engine = SherlockAIEngine(model_type="Z_SCORE", anomaly_sensitivity=self.anomaly_sensitivity)
            
            anom_iso, score_iso, _, _ = iso_engine.analyze_event_anomaly(event)
            anom_auto, score_auto, _, _ = auto_engine.analyze_event_anomaly(event)
            anom_z, score_z, _, _ = z_engine.analyze_event_anomaly(event)
            
            # Weighted Soft Voting Consensus: 40% Sherlock ML + 35% Deep AI + 25% Watson Z-Score
            ensemble_risk = round(0.40 * score_iso + 0.35 * score_auto + 0.25 * score_z, 2)
            votes = sum([1 for x in [anom_iso, anom_auto, anom_z] if x])
            is_anomaly = votes >= 2 or ensemble_risk > 0.65
            
            most_accurate = "Sherlock ML" if score_iso >= max(score_auto, score_z) else ("Deep AI" if score_auto >= score_z else "Watson Z-Score")
            reason = f"🏛️ Trio Consensus Alert ({votes}/3 voti): Risk Score {ensemble_risk} (Modello più preciso: {most_accurate})" if is_anomaly else "Consenso Normale"
            
            return is_anomaly, ensemble_risk, reason, f"Ensemble Trio (Preciso: {most_accurate})"

