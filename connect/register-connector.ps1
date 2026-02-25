Invoke-RestMethod -Uri "http://localhost:8083/connectors/" -Method Post -ContentType "application/json" -InFile ".\connect\connector.json"
Write-Output "Connector registered successfully!"
