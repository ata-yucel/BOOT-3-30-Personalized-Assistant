pipeline {
    agent { label 'boot30-mac' }

    options {
        skipDefaultCheckout()
        disableConcurrentBuilds()
    }

    parameters {
        string(
            name: 'BOOT30_DEPLOY_DIR',
            defaultValue: '',
            description: 'Mac üzerindeki boot30 Compose proje klasörünün tam yolu'
        )
        string(
            name: 'BOOT30_TEST_ORDER_ID',
            defaultValue: '',
            description: 'Demo müşterisine ait bilinen test siparişinin ID’si'
        )
    }

    environment {
        BUILD_IMAGE = "boot30-assistant:jenkins-${env.BUILD_NUMBER}"
    }

    stages {
        stage('Checkout') {
            steps {
                checkout scm
            }
        }

        stage('Build') {
            steps {
                sh 'docker build --tag "$BUILD_IMAGE" services/assistant'
            }
        }

        stage('Test') {
            steps {
                sh '''
                    docker run --rm -i --network none \
                        --mount "type=bind,source=$WORKSPACE/config/personas,target=/config/personas,readonly" \
                        "$BUILD_IMAGE" python - <<'PY'
from pathlib import Path

from main import app
from personas import PersonaCatalog

personas = PersonaCatalog(Path("/config/personas")).refresh()
expected = {"customer-support", "devops-advisor", "technical-coach"}

assert expected <= personas.keys(), "Required personas are missing"
assert "get_order_status" in personas["customer-support"].tools
assert not personas["devops-advisor"].tools
assert not personas["technical-coach"].tools
assert any(route.path == "/chat" for route in app.routes), "Chat route is missing"

print("Assistant imports, persona configuration, and chat route verified")
PY
                '''
            }
        }

        stage('Deploy') {
            steps {
                sh '''
                    set -eu
                    : "${BOOT30_DEPLOY_DIR:?Set BOOT30_DEPLOY_DIR}"
                    : "${BOOT30_TEST_ORDER_ID:?Set BOOT30_TEST_ORDER_ID}"

                    cd "$BOOT30_DEPLOY_DIR"
                    docker tag "$BUILD_IMAGE" boot30-assistant:local
                    docker compose -p boot30 up -d --no-build --no-deps \
                        --wait --wait-timeout 60 assistant
                '''
            }
        }
        stage('Order Smoke Test') {
            environment {
                BOOT30_TEST_API_KEY = credentials('boot30-demo-api-key')
            }
            steps {
                sh 'python3 scripts/smoke-assistant.py'
            }
        }
}
}