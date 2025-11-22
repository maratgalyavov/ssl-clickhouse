import subprocess
import sys
import time

def wait_for_clickhouse(max_attempts=30):
    for i in range(max_attempts):
        try:
            result = subprocess.run(
                ['docker', 'exec', 'clickhouse', 'clickhouse-client', '--query', 'SELECT 1'],
                capture_output=True,
                timeout=5
            )
            if result.returncode == 0:
                print("Clickhouse is ready")
                return True
        except:
            pass
        print(f"Waiting for Clickhouse... ({i+1}/{max_attempts})")
        time.sleep(2)
    return False

def execute_query():
    if not wait_for_clickhouse():
        print("Clickhouse is not available")
        sys.exit(1)
    
    with open('query_max_transaction.sql', 'r') as f:
        query = f.read()
    
    try:
        result = subprocess.run(
            ['docker', 'exec', 'clickhouse', 'clickhouse-client', '--query', query, '--format', 'CSV'],
            capture_output=True,
            text=True,
            timeout=300
        )
        
        if result.returncode != 0:
            print(f"Error executing query: {result.stderr}")
            sys.exit(1)
        
        with open('result.csv', 'w') as f:
            f.write(result.stdout)
        
        print("Query executed successfully. Results saved to result.csv")
        print(f"Rows returned: {len(result.stdout.strip().split('\\n'))}")
        
    except subprocess.TimeoutExpired:
        print("Query execution timeout")
        sys.exit(1)
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    execute_query()

