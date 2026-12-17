# Author: Animesh Kumar Dubey

# Vertex AI as the LLM endpoint (optional). The API is enabled in main.tf when enable_vertex_ai is true;
# each project service account gets roles/aiplatform.user so pods call Gemini or partner models (such as
# Claude on Vertex AI, after enabling it in Model Garden) with their Workload Identity, without API keys.
# Private nodes reach the Vertex AI API through Private Google Access on the subnet.

resource "google_project_iam_member" "vertex_ai_user" {
  for_each = var.enable_vertex_ai ? local.projects : {}

  project = var.project_id
  role    = "roles/aiplatform.user"
  member  = google_service_account.workload[each.key].member

  depends_on = [google_project_service.enabled]
}
