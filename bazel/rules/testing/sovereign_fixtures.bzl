"""Libtest filters that run inside the private Linux owner fixture."""

SERVER_FIXTURES = ["message_processor::sovereign_warm_resume_tests::"]
CLIENT_FIXTURES = [
    "sovereign_callback_integration_tests::",
    "sovereign_callback_socket_tests::",
    "sovereign_supervisor::tests::recovery_actual_server_",
]
