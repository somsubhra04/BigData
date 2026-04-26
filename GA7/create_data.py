import pandas as pd
import numpy as np

# File for Producer 1 (VM)
df1 = pd.DataFrame({
    'id': range(1, 1001), 
    'value': [f"vm_record_{i}" for i in range(1, 1001)],
    'source_file': 'file_1.csv'
})
df1.to_csv('input_prod1.csv', index=False)

# File for Producer 2 (Cloud Function)
df2 = pd.DataFrame({
    'id': range(1001, 2001), 
    'value': [f"cf_record_{i}" for i in range(1001, 2001)],
    'source_file': 'file_2.csv'
})
df2.to_csv('input_prod2.csv', index=False)
