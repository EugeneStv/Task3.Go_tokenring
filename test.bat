@echo off

:start
set /p custom="Nodes: "
echo %custom% nodes
go run tokenring.go %custom%
goto end

:end
echo.
pause >nul
goto start
