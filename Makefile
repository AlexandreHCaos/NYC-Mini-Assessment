.PHONY: lint test terraform-fmt terraform-validate

lint:
\tblack --check .
\tflake8 .

test:
\tpytest

terraform-fmt:
\tcd terraform && terraform fmt -check

terraform-validate:
\tcd terraform && terraform validate
