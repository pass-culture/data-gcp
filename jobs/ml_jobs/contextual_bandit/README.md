# Contextual bandits

This library implements disjoint linear LinUCB and contextual Thompson sampling,
plus IPS and doubly robust (DR) offline evaluation. It does not read from BigQuery,
re-fetch features, deploy models, or define the reward/diversity formula.

Create a policy with the full set of arm IDs and an ordered list of numeric
`context_snapshot` feature names. Include a constant feature in the snapshot if
an intercept is needed. Every decision must provide the arms eligible for that
decision; unknown, duplicate, or empty arm lists are rejected. `predict_proba`
returns a probability for each eligible arm and `select_arm` returns the chosen
arm and its scalar selection probability, which must be logged.

```python
from src.policies import LinUCB, TrainingExample

policy = LinUCB(["vector", "graph"], ["bias", "feature"], seed=42)
snapshot = {"bias": 1.0, "feature": 0.3}
decision = policy.select_arm(snapshot, ["vector", "graph"])
# Once the logged decision has a view and reward:
policy.fit([TrainingExample(snapshot, decision.arm_id, reward=1.0, ViewItem=1)])
policy.save("policy.json")
policy = LinUCB.load("policy.json")
```

Thompson sampling approximates posterior argmax probabilities with a fixed set
of `n_samples` independent normal draws. The actual selection is sampled from
this approximation, so its returned propensity matches the implemented policy,
not an estimate of the probability of a separately sampled action. Finite
sampling can assign zero probability to an arm. LinUCB chooses among tied maximum
scores uniformly. Both policies save model and random-generator state as JSON.

`fit` is incremental: pass `TrainingExample` records containing the historical
`context_snapshot`, chosen `arm_id`, reward, and `ViewItem`. Only records with
`ViewItem = 1` update the model. The caller must join the view indicator to the
logged decision and calculate the reward (including any configurable click and
diversity weights) before calling `fit`. Missing features, unknown viewed arms,
non-finite values, and invalid view indicators are errors.

For evaluation, pass `LoggedEvent` records with their historical eligible arms,
chosen arm, reward, and **scalar propensity of the chosen arm under the logging
policy**. A full logging-probability map is not needed to compute IPS/DR, but
the scalar alone cannot verify the required overlap: the logging policy must
have positive probability for every action the target policy may choose in
each context. The caller must establish that condition from logging-policy
configuration or additional logs. Supply a reward model predicting every
eligible arm, trained independently of the evaluation records (or use
cross-fitting). IPS is unbiased when logged propensities and overlap are
correct; DR additionally relies on correct propensities or a correct reward
model, with the usual independence and overlap assumptions. Both estimate
the value of the supplied fixed policy; do not train it on evaluation events.

From this directory, run `uv sync --all-extras` and
`PYTHONPATH=. uv run pytest tests`.
