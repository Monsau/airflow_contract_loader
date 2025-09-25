import base64
import json

token = '''eyJraWQiOiJHYjM4OWEtOWY3Ni1nZGpzLWE5MmotMDI0MmJrOTQzNTYiLCJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJvcGVuLW1ldGFkYXRhLm9yZyIsInN1YiI6ImdlbmVyaWMtaW5nZXN0aW9uLWJvdCIsInJvbGVzIjpbXSwiZW1haWwiOiJnZW5lcmljLWluZ2VzdGlvbi1ib3RAdGFsZW50eXMuZXUiLCJpc0JvdCI6dHJ1ZSwidG9rZW5UeXBlIjoiQk9UIiwiaWF0IjoxNzU4MTM2NTI4LCJleHAiOm51bGx9.Hy4ed-YPdwKeZ71viL1G2JmQzo-gSdfa7MiKGj8ujgx4znEjuzFqRl15mhqsKjhSjnU-f6v_IV1Qe5kcxxaKScxq3HPPGF6snl2CgZBPXCu9QhSDQBLZO5FIY-vy8h9iLQXOYNoYj79-y7Xqu82O15vLpzHjh4_fOXJ59X0_oiq3NpIrv8eUv93K-nFqDwNPF00SwykEuoRcYNnhWueOy8e_MVkWv66kT74YKqS-iS-c6w18i0YXNnkUwt_RvzMf7-ZI6xuSV7A6xrWdFpC_2rIUJluBR2BWooLwDaA578KkjX8Rqe8VLA2vIBJlKw97Q1JY0a34lRGCiIk2HJBVHQ'''

try:
    payload = token.split('.')[1]
    decoded = base64.b64decode(payload + '==')
    token_info = json.loads(decoded)
    
    print('🔍 Token JWT fourni:')
    print('=' * 40)
    print(f'- Subject: {token_info.get("sub")}')
    print(f'- Email: {token_info.get("email")}')
    print(f'- Is Bot: {token_info.get("isBot")}')
    print(f'- Token Type: {token_info.get("tokenType")}')
    print(f'- Issued At: {token_info.get("iat")}')
    print(f'- Expires: {token_info.get("exp")}')
    print()
    print('✅ Token analysé avec succès')
except Exception as e:
    print(f'❌ Erreur lors de l\'analyse du token: {e}')