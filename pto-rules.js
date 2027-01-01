'use strict';

// Employee roles that need the external approver on the special workflow team
const SPECIAL_PTO_WORKFLOW_ROLES = new Set(['qa', 'lead', 'pm']);

function key(value) {
  return String(value ?? '')
    .trim()
    .toLowerCase();
}

/**
 * Decides how a new leave request starts. The approval path follows the
 * employee's role, not the role of whoever files it.
 *
 * actor/employee: { email, role, team }
 * specialTeam: true when the employee's team is the special workflow team
 *
 * Returns { error } when the filing is not allowed, otherwise
 * { filerRole, status, approvedByPm }. approvedByPm is set when a PM filing for
 * someone else counts as that PM's approval.
 */
function decidePtoFiling({ approvalEnabled, actor, employee, specialTeam }) {
  const filerRole = key(employee.role) || 'dev';
  const decision = (status, approvedByPm = null) => ({
    filerRole,
    status,
    approvedByPm,
  });

  if (!approvalEnabled || actor.role === 'admin') return decision('approved');

  if (actor.role !== 'pm' || key(actor.email) === key(employee.email))
    return decision('pending');

  if (filerRole === 'admin')
    return { error: 'admins must file their own leave' };

  if (specialTeam && SPECIAL_PTO_WORKFLOW_ROLES.has(filerRole)) {
    // Only a PM on that team can stand in for the internal approvals
    return key(actor.team) && key(actor.team) === key(employee.team)
      ? decision('external_pending', actor.email)
      : decision('pending');
  }

  return decision('approved', actor.email);
}

module.exports = { SPECIAL_PTO_WORKFLOW_ROLES, decidePtoFiling };
