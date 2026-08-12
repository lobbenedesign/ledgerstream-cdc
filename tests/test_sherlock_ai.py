from src.ledgerstream_cdc.sherlock_ai import SherlockAIEngine


def _event(amount):
    return {"after": {"entry_id": "X", "amount": amount, "status": "PENDING"}}


class TestZScoreModel:
    def test_flags_amount_far_from_history_as_anomaly(self):
        engine = SherlockAIEngine(model_type="Z_SCORE", anomaly_sensitivity=2.5)
        is_anomaly, risk_score, _, model_name = engine.analyze_event_anomaly(_event(18500.0))
        assert is_anomaly
        assert risk_score > 0
        assert model_name == "Z-Score Heuristic"

    def test_amount_close_to_history_is_not_anomaly(self):
        engine = SherlockAIEngine(model_type="Z_SCORE", anomaly_sensitivity=2.5)
        is_anomaly, _, _, _ = engine.analyze_event_anomaly(_event(340.0))
        assert not is_anomaly

    def test_amount_above_hard_ceiling_is_always_anomaly(self):
        engine = SherlockAIEngine(model_type="Z_SCORE", anomaly_sensitivity=100.0)
        is_anomaly, _, _, _ = engine.analyze_event_anomaly(_event(5001.0))
        assert is_anomaly


class TestAutoencoderModel:
    def test_flags_large_reconstruction_error(self):
        engine = SherlockAIEngine(model_type="AUTOENCODER", anomaly_sensitivity=2.5)
        is_anomaly, _, _, model_name = engine.analyze_event_anomaly(_event(20000.0))
        assert is_anomaly
        assert model_name == "Autoencoder Deep Neural Net"


class TestEnsembleModel:
    def test_ensemble_combines_all_three_models(self):
        engine = SherlockAIEngine(model_type="ENSEMBLE", anomaly_sensitivity=2.5)
        is_anomaly, risk_score, reason, model_name = engine.analyze_event_anomaly(_event(20000.0))
        assert is_anomaly
        assert 0.0 <= risk_score <= 1.0
        assert "Ensemble" in model_name
