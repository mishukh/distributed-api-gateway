document.addEventListener('DOMContentLoaded', () => {
    const tenantList = document.getElementById('tenant-list');
    const loading = document.getElementById('loading');
    const modal = document.getElementById('modal');
    const btnNewTenant = document.getElementById('btn-new-tenant');
    const btnCancel = document.getElementById('btn-cancel');
    const tenantForm = document.getElementById('tenant-form');

    const API_URL = 'http://127.0.0.1:9002/admin/tenants';

    // Fetch and render tenants
    async function loadTenants() {
        try {
            const res = await fetch(API_URL);
            if (!res.ok) throw new Error('Failed to fetch');
            const tenants = await res.json();
            
            tenantList.innerHTML = '';
            if (tenants && tenants.length > 0) {
                tenants.forEach(t => {
                    const tr = document.createElement('tr');
                    tr.innerHTML = `
                        <td><strong>${t.id}</strong></td>
                        <td><span style="text-transform:capitalize">${t.tier}</span></td>
                        <td><code class="api-key-cell">${t.api_key}</code></td>
                        <td>$${t.budget_limit.toFixed(2)}</td>
                        <td>${t.weight}</td>
                    `;
                    tenantList.appendChild(tr);
                });
            } else {
                tenantList.innerHTML = '<tr><td colspan="5" style="text-align:center;color:var(--text-muted)">No tenants found.</td></tr>';
            }
        } catch (err) {
            console.error(err);
            tenantList.innerHTML = '<tr><td colspan="5" style="text-align:center;color:var(--danger)">Error loading tenants. Is the Gateway running?</td></tr>';
        } finally {
            loading.style.display = 'none';
        }
    }

    // Modal controls
    btnNewTenant.addEventListener('click', () => {
        modal.classList.remove('hidden');
    });

    btnCancel.addEventListener('click', () => {
        modal.classList.add('hidden');
        tenantForm.reset();
    });

    // Form submission
    tenantForm.addEventListener('submit', async (e) => {
        e.preventDefault();
        
        const orgId = document.getElementById('orgId').value;
        const apiKey = document.getElementById('apiKey').value;
        const tier = document.getElementById('tier').value;
        const budget = document.getElementById('budget').value;
        const weight = document.getElementById('weight').value;

        try {
            const url = new URL(API_URL);
            url.searchParams.append('id', orgId);
            url.searchParams.append('api_key', apiKey);
            url.searchParams.append('tier', tier);
            url.searchParams.append('budget', budget);
            url.searchParams.append('weight', weight);

            const res = await fetch(url.toString(), {
                method: 'POST'
            });

            if (!res.ok) {
                const text = await res.text();
                throw new Error(text);
            }

            // Success
            modal.classList.add('hidden');
            tenantForm.reset();
            loading.style.display = 'block';
            tenantList.innerHTML = '';
            await loadTenants();

        } catch (err) {
            alert(`Failed to create tenant: ${err.message}`);
        }
    });

    // Init
    loadTenants();
});
