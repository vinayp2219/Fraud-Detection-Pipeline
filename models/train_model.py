import pickle
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler

print("Generating Training Data")

np.random.seed(42)
n_samples = 10000

data = {
    'amount':np.random.exponential(800,n_samples),
    'txn_count_last_hour':np.random.randint(1,10,n_samples),
    'location_lat': np.random.uniform(8.0,35.0,n_samples),
    'location_lon': np.random.uniform(68.0,97.0,n_samples),
    'is_new_merchant': np.random.randint(0,2,n_samples),
    'hour_of_day': np.random.randint(0,24,n_samples),
}

fraud_samples={
    'amount':np.random.randint(45000,150000,500),
    'txn_count_last_hour':np.random.randint(25,50,500),
    'location_lat':np.random.uniform(-90.0,90.0,500),
    'location_lon':np.random.uniform(-180.0,180.0,500),
    'is_new_merchant': np.ones(500),
    'hour_of_day': np.random.randint(0,24,500),
}

df_normal = pd.DataFrame(data)
df_fraud = pd.DataFrame(fraud_samples)
df = pd.concat([df_normal,df_fraud],ignore_index=True)

features = ['amount','txn_count_last_hour','location_lat','location_lon','is_new_merchant','hour_of_day']

X=df[features].values

print("Training Scaler..")
scaler = StandardScaler()
X_scaled=scaler.fit_transform(X)

print("Training Isolation Forest..")
model = IsolationForest(
    n_estimators = 100,
    contamination=0.05,
    random_state=42,
    n_jobs=-1
)
model.fit(X_scaled)

print("Saving model and scaler")
with open('/opt/models/isolation_forest.pkl', 'wb') as f:
    pickle.dump(model,f)
    
with open('/opt/models/scaler.pkl', 'wb') as f:
    pickle.dump(scaler,f)
    
print("Done.Model Saved")

test = np.array([[150000, 40, -45.0,-120.0,1,3]])
test_scaled = scaler.transform(test)
score=model.decision_function(test_scaled)[0]
prediction = model.predict(test_scaled)[0]
print(f"Test fraud Score:{score}, prediction:{'FRAUD' if prediction==-1 else 'LEGIT'}")

      