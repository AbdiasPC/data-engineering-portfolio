# The shared data operations catalog: monitoring tables for every project in
# the portfolio, not only the retail scenario. Each project names its tables
# <project>_<table> (retail_executions, retail_step_details, ...) and keeps
# their files in its own lake under ops/.

locals {
  tags = merge(
    {
      project    = "data-engineering-portfolio"
      purpose    = "data-operations-monitoring"
      managed_by = "terraform"
    },
    var.tags,
  )
}

resource "aws_glue_catalog_database" "ops" {
  catalog_id  = var.catalog_account_id
  name        = var.database_name
  description = "Data operations monitoring for every project: executions, step details, data quality and cost. Tables are named <project>_<table>."
  tags        = var.tag_catalog ? local.tags : {}
}
