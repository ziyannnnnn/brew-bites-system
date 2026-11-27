// Brew & Bites App

import { initializeApp } from 'https://www.gstatic.com/firebasejs/11.0.2/firebase-app.js';
import {
  initializeFirestore,
  collection,
  doc,
  getDoc,
  getDocs,
  setDoc,
  updateDoc,
  deleteDoc,
  query,
  where,
  onSnapshot,
  runTransaction,
  writeBatch
} from 'https://www.gstatic.com/firebasejs/11.0.2/firebase-firestore.js';
import { firebaseConfig, isFirebaseConfigured } from './firebase-config.js';

const OUTLET_ID = 'outlet_01';

const KEYS = {
  CART: 'bnb_cart_v1',
  SESSION: 'bnb_session_v1',
  ACTIVE_ORDER: 'bnb_active_order_v1',
  STAFF_SESSION: 'bnb_staff_session_v1',
  LAST_RESERVATION: 'bnb_last_reservation_v1'
};

const DEFAULT_STAFF_ACCOUNTS = [
  {
    id: '01139128915_BARTENDER',
    outletId: OUTLET_ID,
    name: 'Counter Barista',
    phone: '011-3912 8915',
    phoneNormalized: '01139128915',
    role: 'BARTENDER',
    pin: '0000',
    active: true
  },
  {
    id: '01139128915_OWNER',
    outletId: OUTLET_ID,
    name: 'Store Owner',
    phone: '011-3912 8915',
    phoneNormalized: '01139128915',
    role: 'OWNER',
    pin: '8888',
    active: true
  }
];

const CATALOG = [
  { id: 'espresso', name: 'Signature Espresso', price: 12.00, category: 'drink', image: 'images/coffee1.jpg', file: 'product-espresso.html' },
  { id: 'croissant', name: 'Butter Croissant', price: 8.00, category: 'pastry', image: 'images/pastry1.jpg', file: 'product-croissant.html' },
  { id: 'cake', name: 'Velvet Cake', price: 15.00, category: 'pastry', image: 'images/cake1.jpg', file: 'product-cake.html' },
  { id: 'macchiato', name: 'Caramel Macchiato', price: 14.00, category: 'drink', image: 'images/coffee2.jpg', file: 'product-macchiato.html' },
  { id: 'muffin', name: 'Blueberry Muffin', price: 7.00, category: 'pastry', image: 'images/pastry2.jpg', file: 'product-muffin.html' },
  { id: 'matcha', name: 'Matcha Latte', price: 13.00, category: 'drink', image: 'images/coffee3.jpg', file: 'product-matcha.html' },
  { id: 'roll', name: 'Cinnamon Roll', price: 9.00, category: 'pastry', image: 'images/pastry3.jpg', file: 'product-roll.html' },
  { id: 'toast', name: 'Avocado Toast', price: 18.00, category: 'food', image: 'images/food.jpg', file: 'product-toast.html' }
];

// Firebase Initialization
const configured = isFirebaseConfigured();
let firebaseApp = null;
let db = null;

if (configured) {
  firebaseApp = initializeApp(firebaseConfig);
  db = initializeFirestore(firebaseApp, { experimentalAutoDetectLongPolling: true });
}

function ensureDb() {
  if (!db) {
    throw new Error('Firebase is not configured yet. Paste your Firebase keys into js/firebase-config.js.');
  }
  return db;
}

// Utility Helpers
function nowIso() {
  return new Date().toISOString();
}

function daysOffsetIso(days) {
  const d = new Date();
  d.setDate(d.getDate() + days);
  return d.toISOString();
}

function generateId(prefix) {
  const rand = Math.floor(1000 + Math.random() * 9000);
  return `${prefix}_${Date.now()}_${rand}`;
}

function getDaysRemaining(expiresAt) {
  const now = Date.now();
  const exp = new Date(expiresAt).getTime();
  return Math.ceil((exp - now) / (1000 * 60 * 60 * 24));
}

function computeMemberStatus(expiresAt) {
  const diffDays = getDaysRemaining(expiresAt);
  if (diffDays > 7) return 'ACTIVE';
  if (diffDays >= 0) return 'EXPIRING_SOON';
  if (diffDays >= -7) return 'FROZEN_GRACE';
  return 'EXPIRED_RESET';
}

function isBirthdayMonth(dob) {
  if (!dob) return false;
  const parts = dob.split('-');
  if (parts.length < 2) return false;
  const birthMonth = parseInt(parts[1], 10) - 1;
  return birthMonth === new Date().getMonth();
}

const MY_MOBILE_REGEX = /^01[0-9]{8,9}$/;
const MY_MOBILE_ERROR = 'Please enter a valid Malaysian mobile number (10–11 digits starting with 01, e.g. 012-345 6789).';

function normalizePhone(phone) {
  let digits = String(phone || '').replace(/[^0-9]/g, '');
  if (digits.startsWith('60') && digits.length >= 10) {
    digits = '0' + digits.slice(2);
  }
  return digits;
}

function isValidMalaysianPhone(phone) {
  return MY_MOBILE_REGEX.test(normalizePhone(phone));
}

function getLocalTodayDateStr() {
  const d = new Date();
  const y = d.getFullYear();
  const m = String(d.getMonth() + 1).padStart(2, '0');
  const day = String(d.getDate()).padStart(2, '0');
  return `${y}-${m}-${day}`;
}

function formatTimeSlot12h(time24) {
  const parts = String(time24 || '').split(':');
  const h = parseInt(parts[0], 10);
  const min = parts[1] || '00';
  if (isNaN(h)) return String(time24 || '');
  const ampm = h >= 12 ? 'PM' : 'AM';
  const h12 = h % 12 === 0 ? 12 : h % 12;
  return `${h12}:${min} ${ampm}`;
}

function generateReservationCode() {
  return `RSV-${Math.floor(10000 + Math.random() * 90000)}`;
}

async function commitDocBatches(store, docs, buildPayload) {
  let count = 0;
  for (let i = 0; i < docs.length; i += 450) {
    const batch = writeBatch(store);
    const slice = docs.slice(i, i + 450);
    slice.forEach(d => batch.update(d.ref, buildPayload(d)));
    await batch.commit();
    count += slice.length;
  }
  return count;
}

function toWaMePhone(phone) {
  const norm = normalizePhone(phone);
  if (norm.startsWith('0')) return '60' + norm.slice(1);
  return norm;
}

function generateTicketCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '#';
  for (let i = 0; i < 4; i++) {
    code += chars.charAt(Math.floor(Math.random() * chars.length));
  }
  return code;
}

function escapeHtml(str) {
  return String(str || '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function findCatalogItem(idOrName) {
  if (!idOrName) return null;
  const target = String(idOrName).toLowerCase().trim();
  return CATALOG.find(c => c.id === target || c.name.toLowerCase() === target) || null;
}

function showConfigBanner(containerId = null) {
  if (configured) return;
  if (document.getElementById('bnb-config-banner')) return;

  const banner = document.createElement('div');
  banner.id = 'bnb-config-banner';
  banner.className = 'bnb-config-banner';
  banner.innerHTML = `
    <div style="font-weight: 900; letter-spacing: 1.5px; text-transform: uppercase; margin-bottom: 4px;">
      Cloud Firestore Setup Required
    </div>
    <div style="font-size: 0.78rem; line-height: 1.5;">
      Paste your Firebase project keys into <code>js/firebase-config.js</code> and apply the security rules in <code>README.md</code> to activate cloud members, vouchers, orders, and audit logs.
    </div>
  `;

  const host = (containerId && document.getElementById(containerId)) || document.getElementById('page-wrapper') || document.body;
  const nav = host.querySelector('#page-hori-navi, .pwa-top-nav');
  if (nav && nav.nextSibling) {
    host.insertBefore(banner, nav.nextSibling);
  } else {
    host.prepend(banner);
  }
}

async function withButtonLoading(el, loadingText, asyncFn) {
  if (!el) return asyncFn();
  const isInput = el.tagName === 'INPUT';
  const origText = isInput ? el.value : el.textContent;
  el.disabled = true;
  if (isInput) el.value = loadingText;
  else el.textContent = loadingText;
  try {
    return await asyncFn();
  } finally {
    el.disabled = false;
    if (isInput) el.value = origText;
    else el.textContent = origText;
  }
}

// Toast Notifications
const Toast = {
  show(message, actionText = null, actionCallback = null) {
    let toast = document.getElementById('bnb-toast');
    if (!toast) {
      toast = document.createElement('div');
      toast.id = 'bnb-toast';
      toast.className = 'bnb-toast-notification';
      document.body.appendChild(toast);
    }

    toast.innerHTML = `
      <span class="bnb-toast-msg">${escapeHtml(message)}</span>
      ${actionText ? `<button type="button" class="bnb-toast-action" id="bnb-toast-btn">${escapeHtml(actionText)}</button>` : ''}
    `;

    if (actionText && typeof actionCallback === 'function') {
      const btn = document.getElementById('bnb-toast-btn');
      if (btn) btn.onclick = actionCallback;
    }

    toast.classList.add('visible');
    if (toast._timeout) clearTimeout(toast._timeout);
    toast._timeout = setTimeout(() => {
      toast.classList.remove('visible');
    }, 3600);
  }
};

// Loyalty Engine
const Loyalty = {
  async getMembers() {
    const store = ensureDb();
    const snap = await getDocs(collection(store, 'members'));
    const members = [];
    const batch = writeBatch(store);
    let dirty = false;

    snap.forEach(docSnap => {
      const m = { id: docSnap.id, outletId: OUTLET_ID, ...docSnap.data() };
      const computed = computeMemberStatus(m.expiresAt);
      if (m.status !== computed) {
        m.status = computed;
        batch.update(docSnap.ref, { status: computed, outletId: OUTLET_ID });
        dirty = true;
      }
      members.push(m);
    });

    if (dirty) {
      await batch.commit().catch(() => {});
    }

    members.sort((a, b) => (a.name || '').localeCompare(b.name || ''));
    return members;
  },

  async getMemberByPhone(phone) {
    const store = ensureDb();
    const norm = normalizePhone(phone);
    if (!norm) return null;

    const ref = doc(store, 'members', norm);
    const snap = await getDoc(ref);
    if (!snap.exists()) return null;

    const member = { id: snap.id, outletId: OUTLET_ID, ...snap.data() };
    const computed = computeMemberStatus(member.expiresAt);
    if (member.status !== computed) {
      member.status = computed;
      await updateDoc(ref, { status: computed, outletId: OUTLET_ID }).catch(() => {});
    }
    return member;
  },

  async getMemberById(id) {
    return this.getMemberByPhone(id);
  },

  async authenticate(phone, pin) {
    const store = ensureDb();
    const norm = normalizePhone(phone);
    if (!norm) {
      return { success: false, error: 'Please enter a valid phone number.' };
    }

    const ref = doc(store, 'members', norm);
    const snap = await getDoc(ref);
    if (!snap.exists()) {
      return { success: false, error: 'Phone number not registered with Brew & Bites Club.' };
    }

    const member = { id: snap.id, outletId: OUTLET_ID, ...snap.data() };
    member.status = computeMemberStatus(member.expiresAt);

    if (member.pinLockedUntil) {
      const lockMs = new Date(member.pinLockedUntil).getTime();
      if (Date.now() < lockMs) {
        const mins = Math.ceil((lockMs - Date.now()) / 60000);
        return { success: false, error: `Account locked due to 5 failed PIN attempts. Try again in ${mins} min.` };
      }
      member.pinLockedUntil = null;
      member.pinFailedAttempts = 0;
    }

    if (String(member.pin) !== String(pin).trim()) {
      const nextAttempts = (member.pinFailedAttempts || 0) + 1;
      if (nextAttempts >= 5) {
        const lockUntil = new Date(Date.now() + 15 * 60 * 1000).toISOString();
        await updateDoc(ref, { pinFailedAttempts: nextAttempts, pinLockedUntil: lockUntil });
        return { success: false, error: 'Incorrect PIN. 5 failed attempts reached — locked for 15 minutes.' };
      }
      await updateDoc(ref, { pinFailedAttempts: nextAttempts, pinLockedUntil: null });
      return { success: false, error: `Incorrect PIN. ${5 - nextAttempts} attempts remaining before 15-min lockout.` };
    }

    await updateDoc(ref, {
      pinFailedAttempts: 0,
      pinLockedUntil: null,
      status: member.status,
      outletId: OUTLET_ID
    });
    member.pinFailedAttempts = 0;
    member.pinLockedUntil = null;

    return { success: true, member };
  },

  async createMember({ name, phone, dob, pin, performedBy = 'CUSTOMER' }) {
    const store = ensureDb();
    const cleanDisplay = String(phone || '').trim();
    const norm = normalizePhone(cleanDisplay);
    if (!MY_MOBILE_REGEX.test(norm)) {
      throw new Error(MY_MOBILE_ERROR);
    }

    const finalPin = pin ? String(pin).trim() : norm.slice(-4);
    if (!/^\d{4}$/.test(finalPin)) {
      throw new Error('PIN must be exactly 4 digits.');
    }

    const memberRef = doc(store, 'members', norm);
    const txnId = generateId('txn');
    const txnRef = doc(store, 'transactions', txnId);
    const ts = nowIso();
    const expiresAt = daysOffsetIso(180);

    const newMember = {
      id: norm,
      outletId: OUTLET_ID,
      name: String(name || '').trim(),
      phone: cleanDisplay,
      phoneNormalized: norm,
      dob: dob || '',
      pin: finalPin,
      pinFailedAttempts: 0,
      pinLockedUntil: null,
      pointsBalance: 0,
      lifetimePoints: 0,
      registeredAt: ts,
      lastRenewedAt: ts,
      expiresAt: expiresAt,
      status: 'ACTIVE',
      lastReminderSentAt: null
    };

    const txnDoc = {
      id: txnId,
      outletId: OUTLET_ID,
      timestamp: ts,
      type: 'REGISTER',
      memberId: norm,
      memberName: newMember.name,
      pointsDelta: 0,
      balanceAfter: 0,
      amountSpentRM: null,
      reference: 'New Membership Activated (+180 Days Validity)',
      performedBy: performedBy
    };

    await runTransaction(store, async (tx) => {
      const existing = await tx.get(memberRef);
      if (existing.exists()) {
        throw new Error('A member with this phone number is already registered.');
      }
      tx.set(memberRef, newMember);
      tx.set(txnRef, txnDoc);
    });

    return newMember;
  },

  async updateMember(oldMemberId, { name, phone, dob, pin }) {
    const store = ensureDb();
    const oldId = String(oldMemberId || '').trim();
    const cleanName = String(name || '').trim();
    const cleanDisplay = String(phone || '').trim();
    const newNorm = normalizePhone(cleanDisplay);
    const cleanDob = String(dob || '').trim();
    const cleanPin = String(pin || '').trim();

    if (!oldId) throw new Error('Invalid member identifier.');
    if (!cleanName) throw new Error('Member name is required.');
    if (!MY_MOBILE_REGEX.test(newNorm)) {
      throw new Error(MY_MOBILE_ERROR);
    }
    if (cleanPin && !/^\d{4}$/.test(cleanPin)) {
      throw new Error('PIN must be exactly 4 digits.');
    }

    const oldRef = doc(store, 'members', oldId);

    if (newNorm === oldId) {
      const updatedMember = await runTransaction(store, async (tx) => {
        const snap = await tx.get(oldRef);
        if (!snap.exists()) throw new Error('Member account not found.');
        const existing = snap.data();
        const updates = {
          outletId: OUTLET_ID,
          name: cleanName,
          phone: cleanDisplay,
          phoneNormalized: newNorm,
          dob: cleanDob
        };
        if (cleanPin) {
          updates.pin = cleanPin;
          updates.pinFailedAttempts = 0;
          updates.pinLockedUntil = null;
        }
        tx.update(oldRef, updates);
        const merged = { id: oldId, ...existing, ...updates };
        merged.status = computeMemberStatus(merged.expiresAt);
        return merged;
      });

      const activeSess = Auth.getSession();
      if (activeSess && (String(activeSess.memberId) === oldId || normalizePhone(activeSess.memberId) === oldId)) {
        Auth.setSession(updatedMember);
      }

      return {
        member: updatedMember,
        migratedPhone: false,
        migratedVouchers: 0,
        migratedTransactions: 0,
        warning: null
      };
    }

    // Phone Migration
    const newRef = doc(store, 'members', newNorm);
    const [vSnap, tSnap] = await Promise.all([
      getDocs(query(collection(store, 'vouchers'), where('memberId', '==', oldId))),
      getDocs(query(collection(store, 'transactions'), where('memberId', '==', oldId)))
    ]);

    let migratedMember;
    try {
      migratedMember = await runTransaction(store, async (tx) => {
        const oldSnap = await tx.get(oldRef);
        const newSnap = await tx.get(newRef);
        if (!oldSnap.exists()) throw new Error('Member account not found.');
        if (newSnap.exists()) throw new Error('Another member is already registered with this phone number.');

        const oldData = oldSnap.data();
        const nextDoc = {
          ...oldData,
          id: newNorm,
          outletId: OUTLET_ID,
          name: cleanName,
          phone: cleanDisplay,
          phoneNormalized: newNorm,
          dob: cleanDob,
          status: computeMemberStatus(oldData.expiresAt),
          pin: cleanPin || String(oldData.pin || newNorm.slice(-4)),
          pinFailedAttempts: cleanPin ? 0 : (oldData.pinFailedAttempts || 0),
          pinLockedUntil: cleanPin ? null : (oldData.pinLockedUntil || null)
        };

        tx.set(newRef, nextDoc);
        tx.delete(oldRef);
        return nextDoc;
      });
    } catch (err) {
      if (err && (err.code === 'permission-denied' || /permission/i.test(err.message || ''))) {
        throw new Error('Phone migration requires Firestore rules allowing delete on "members". Update Rules in README.md and try again.');
      }
      throw err;
    }

    const migratedVouchers = await commitDocBatches(store, vSnap.docs, () => ({
      memberId: newNorm,
      outletId: OUTLET_ID
    }));

    let migratedTransactions = 0;
    let warning = null;
    if (tSnap.docs.length > 0) {
      try {
        migratedTransactions = await commitDocBatches(store, tSnap.docs, () => ({
          memberId: newNorm,
          memberName: cleanName,
          outletId: OUTLET_ID
        }));
      } catch (err) {
        if (err && (err.code === 'permission-denied' || /permission/i.test(err.message || ''))) {
          warning = 'Member & vouchers migrated, but Firestore rules blocked updating historical transactions (update transactions rules in README.md).';
        } else {
          throw err;
        }
      }
    }

    const activeSess = Auth.getSession();
    if (activeSess && (String(activeSess.memberId) === oldId || normalizePhone(activeSess.memberId) === oldId)) {
      Auth.setSession(migratedMember);
    }

    return {
      member: migratedMember,
      migratedPhone: true,
      migratedVouchers,
      migratedTransactions,
      warning
    };
  },

  async deleteMember(memberId) {
    const store = ensureDb();
    const cleanId = String(memberId || '').trim();
    if (!cleanId) throw new Error('Invalid member identifier.');

    const memberRef = doc(store, 'members', cleanId);
    const snap = await getDoc(memberRef);
    if (!snap.exists()) {
      throw new Error('Member account not found.');
    }
    const memberData = snap.data();

    try {
      await deleteDoc(memberRef);
    } catch (err) {
      if (err && (err.code === 'permission-denied' || /permission/i.test(err.message || ''))) {
        throw new Error('Deleting a member requires Firestore rules allowing delete on "members". Update Rules in README.md and try again.');
      }
      throw err;
    }

    const vSnap = await getDocs(query(collection(store, 'vouchers'), where('memberId', '==', cleanId)));
    const voidableDocs = vSnap.docs.filter(d => {
      const st = d.data().status;
      return st === 'STORED' || st === 'ACTIVE_TICKET';
    });
    if (voidableDocs.length > 0) {
      await commitDocBatches(store, voidableDocs, () => ({
        status: 'VOIDED',
        outletId: OUTLET_ID
      }));
    }

    const activeSess = Auth.getSession();
    if (activeSess && (String(activeSess.memberId) === cleanId || normalizePhone(activeSess.memberId) === cleanId)) {
      localStorage.removeItem(KEYS.SESSION);
      Auth.updateNavUserState();
    }

    return { deletedId: cleanId, name: memberData.name || cleanId };
  },

  async addPoints(memberId, amountSpentRM, reference = 'Counter Bill', performedBy = 'BARTENDER') {
    const store = ensureDb();
    const norm = normalizePhone(memberId);
    const rmVal = Number(amountSpentRM);
    if (isNaN(rmVal) || rmVal <= 0) {
      throw new Error('Invalid bill amount.');
    }

    const memberRef = doc(store, 'members', norm);
    const txnId = generateId('txn');
    const txnRef = doc(store, 'transactions', txnId);
    const pointsEarned = Math.round(rmVal * 10);

    const updatedMember = await runTransaction(store, async (tx) => {
      const snap = await tx.get(memberRef);
      if (!snap.exists()) throw new Error('Member not found.');

      const m = snap.data();
      const newBalance = (m.pointsBalance || 0) + pointsEarned;
      const newLifetime = (m.lifetimePoints || 0) + pointsEarned;

      tx.update(memberRef, {
        pointsBalance: newBalance,
        lifetimePoints: newLifetime,
        outletId: OUTLET_ID
      });

      tx.set(txnRef, {
        id: txnId,
        outletId: OUTLET_ID,
        timestamp: nowIso(),
        type: 'EARN',
        memberId: norm,
        memberName: m.name,
        pointsDelta: pointsEarned,
        balanceAfter: newBalance,
        amountSpentRM: rmVal,
        reference: `${reference} (RM ${rmVal.toFixed(2)})`,
        performedBy: performedBy
      });

      return { id: norm, outletId: OUTLET_ID, ...m, pointsBalance: newBalance, lifetimePoints: newLifetime };
    });

    Auth.syncCachedBalance(norm, updatedMember.pointsBalance);
    return { member: updatedMember, pointsEarned };
  },

  async renewMembership(memberId, performedBy = 'BARTENDER') {
    const store = ensureDb();
    const norm = normalizePhone(memberId);
    const memberRef = doc(store, 'members', norm);
    const txnId = generateId('txn');
    const txnRef = doc(store, 'transactions', txnId);

    const updatedMember = await runTransaction(store, async (tx) => {
      const snap = await tx.get(memberRef);
      if (!snap.exists()) throw new Error('Member not found.');

      const m = snap.data();
      const prevStatus = computeMemberStatus(m.expiresAt);
      const ts = nowIso();
      const newExpires = daysOffsetIso(180);

      tx.update(memberRef, {
        lastRenewedAt: ts,
        expiresAt: newExpires,
        status: 'ACTIVE',
        lastReminderSentAt: null,
        outletId: OUTLET_ID
      });

      tx.set(txnRef, {
        id: txnId,
        outletId: OUTLET_ID,
        timestamp: ts,
        type: 'RENEW',
        memberId: norm,
        memberName: m.name,
        pointsDelta: 0,
        balanceAfter: m.pointsBalance || 0,
        amountSpentRM: null,
        reference: `Renewed +180 Days (from ${prevStatus.replace('_', ' ')} → ACTIVE)`,
        performedBy: performedBy
      });

      return { id: norm, outletId: OUTLET_ID, ...m, lastRenewedAt: ts, expiresAt: newExpires, status: 'ACTIVE', lastReminderSentAt: null };
    });

    return updatedMember;
  },

  async getVouchersForMember(memberId) {
    const store = ensureDb();
    const norm = normalizePhone(memberId);
    const q = query(collection(store, 'vouchers'), where('memberId', '==', norm));
    const snap = await getDocs(q);

    const vouchers = [];
    const batch = writeBatch(store);
    let dirty = false;

    snap.forEach(docSnap => {
      const v = { id: docSnap.id, outletId: OUTLET_ID, ...docSnap.data() };
      if (v.status === 'ACTIVE_TICKET' && v.ticketExpiresAt && new Date(v.ticketExpiresAt).getTime() < Date.now()) {
        v.status = 'EXPIRED';
        batch.update(docSnap.ref, { status: 'EXPIRED' });
        dirty = true;
      } else if (v.status === 'STORED' && v.expiresAt && new Date(v.expiresAt).getTime() < Date.now()) {
        v.status = 'EXPIRED';
        batch.update(docSnap.ref, { status: 'EXPIRED' });
        dirty = true;
      }
      vouchers.push(v);
    });

    if (dirty) await batch.commit().catch(() => {});
    vouchers.sort((a, b) => new Date(b.createdAt).getTime() - new Date(a.createdAt).getTime());
    return vouchers;
  },

  async getAvailableStoredVouchers(memberId) {
    const all = await this.getVouchersForMember(memberId);
    return all.filter(v => v.status === 'STORED' && new Date(v.expiresAt).getTime() > Date.now());
  },

  async redeemVoucher(memberId) {
    const store = ensureDb();
    const norm = normalizePhone(memberId);
    const memberRef = doc(store, 'members', norm);
    const voucherId = generateId('vch');
    const voucherRef = doc(store, 'vouchers', voucherId);
    const txnId = generateId('txn');
    const txnRef = doc(store, 'transactions', txnId);
    const ts = nowIso();
    const exp = daysOffsetIso(30);

    const voucherDoc = {
      id: voucherId,
      memberId: norm,
      outletId: OUTLET_ID,
      title: 'Free Handcrafted Drink',
      costPoints: 1000,
      createdAt: ts,
      expiresAt: exp,
      status: 'STORED',
      ticketCode: null,
      ticketExpiresAt: null,
      redeemedAt: null,
      redeemedOrderId: null
    };

    const newBalance = await runTransaction(store, async (tx) => {
      const snap = await tx.get(memberRef);
      if (!snap.exists()) throw new Error('Member not found.');

      const m = snap.data();
      const status = computeMemberStatus(m.expiresAt);
      if (status === 'FROZEN_GRACE' || status === 'EXPIRED_RESET') {
        throw new Error(`Account is ${status.replace('_', ' ')}. Renew at counter to unlock redemptions.`);
      }
      if ((m.pointsBalance || 0) < 1000) {
        throw new Error('Insufficient points. 1,000 PTS required.');
      }

      const bal = m.pointsBalance - 1000;
      tx.update(memberRef, { pointsBalance: bal, outletId: OUTLET_ID });
      tx.set(voucherRef, voucherDoc);
      tx.set(txnRef, {
        id: txnId,
        outletId: OUTLET_ID,
        timestamp: ts,
        type: 'REDEEM_VOUCHER',
        memberId: norm,
        memberName: m.name,
        pointsDelta: -1000,
        balanceAfter: bal,
        amountSpentRM: null,
        reference: 'Converted 1,000 PTS into Free Drink Voucher (Valid 30d)',
        performedBy: 'CUSTOMER'
      });
      return bal;
    });

    Auth.syncCachedBalance(norm, newBalance);
    return voucherDoc;
  },

  async activateTicket(voucherId) {
    const store = ensureDb();
    const voucherRef = doc(store, 'vouchers', voucherId);
    const snap = await getDoc(voucherRef);
    if (!snap.exists()) throw new Error('Voucher not found.');

    const v = { id: snap.id, ...snap.data() };
    const member = await this.getMemberById(v.memberId);
    if (member) {
      const status = computeMemberStatus(member.expiresAt);
      if (status === 'FROZEN_GRACE' || status === 'EXPIRED_RESET') {
        throw new Error(`Account is ${status.replace('_', ' ')}. Renew at counter before using vouchers.`);
      }
    }

    if (v.status === 'REDEEMED') throw new Error('This voucher has already been used.');
    if (v.status === 'EXPIRED') throw new Error('This voucher has expired.');

    if (v.status === 'ACTIVE_TICKET' && v.ticketExpiresAt && new Date(v.ticketExpiresAt).getTime() > Date.now()) {
      return v;
    }

    const code = generateTicketCode();
    const ticketExpiresAt = new Date(Date.now() + 15 * 60 * 1000).toISOString();

    await updateDoc(voucherRef, {
      status: 'ACTIVE_TICKET',
      ticketCode: code,
      ticketExpiresAt: ticketExpiresAt,
      outletId: OUTLET_ID
    });

    return { ...v, status: 'ACTIVE_TICKET', ticketCode: code, ticketExpiresAt };
  },

  async burnTicket(ticketCode, performedBy = 'BARTENDER') {
    const store = ensureDb();
    const clean = String(ticketCode || '').trim().toUpperCase();
    const formatted = clean.startsWith('#') ? clean : '#' + clean;

    const q = query(collection(store, 'vouchers'), where('ticketCode', '==', formatted));
    const snap = await getDocs(q);

    let activeVoucherDoc = null;
    snap.forEach(d => {
      if (d.data().status === 'ACTIVE_TICKET') activeVoucherDoc = d;
    });

    if (!activeVoucherDoc) {
      return { success: false, error: `No active 15-min ticket found matching ${formatted}.` };
    }

    const vData = activeVoucherDoc.data();
    if (new Date(vData.ticketExpiresAt).getTime() < Date.now()) {
      await updateDoc(activeVoucherDoc.ref, { status: 'EXPIRED' });
      return { success: false, error: `Ticket ${formatted} has expired (past 15-min window).` };
    }

    const memberRef = doc(store, 'members', vData.memberId);
    const txnId = generateId('txn');
    const txnRef = doc(store, 'transactions', txnId);
    const ts = nowIso();

    const resultMember = await runTransaction(store, async (tx) => {
      const vSnap = await tx.get(activeVoucherDoc.ref);
      if (!vSnap.exists() || vSnap.data().status !== 'ACTIVE_TICKET') {
        throw new Error('Ticket is no longer active.');
      }
      const mSnap = await tx.get(memberRef);
      const mData = mSnap.exists() ? mSnap.data() : null;

      tx.update(activeVoucherDoc.ref, {
        status: 'REDEEMED',
        redeemedAt: ts,
        outletId: OUTLET_ID
      });

      tx.set(txnRef, {
        id: txnId,
        outletId: OUTLET_ID,
        timestamp: ts,
        type: 'BURN_TICKET',
        memberId: vData.memberId,
        memberName: mData ? mData.name : 'Unknown Member',
        pointsDelta: 0,
        balanceAfter: mData ? (mData.pointsBalance || 0) : 0,
        amountSpentRM: null,
        reference: `Counter Verified & Burned Pass ${formatted}`,
        performedBy: performedBy
      });

      return mData ? { id: vData.memberId, ...mData } : null;
    });

    return {
      success: true,
      voucher: { id: activeVoucherDoc.id, ...vData, status: 'REDEEMED', redeemedAt: ts },
      member: resultMember
    };
  },

  async transferPoints(fromMemberId, toPhone, points, pin) {
    const store = ensureDb();
    const senderId = normalizePhone(fromMemberId);
    const recipientId = normalizePhone(toPhone);

    const numPoints = parseInt(points, 10);
    if (isNaN(numPoints) || numPoints < 100) {
      throw new Error('Minimum transfer amount is 100 PTS.');
    }
    if (!recipientId || recipientId.length < 9) {
      throw new Error('Please enter a valid recipient phone number.');
    }
    if (recipientId === senderId) {
      throw new Error('You cannot transfer points to your own account.');
    }

    const authRes = await this.authenticate(senderId, pin);
    if (!authRes.success) {
      throw new Error(authRes.error);
    }

    const senderRef = doc(store, 'members', senderId);
    const recipientRef = doc(store, 'members', recipientId);
    const outTxnId = generateId('txn') + '_out';
    const inTxnId = generateId('txn') + '_in';
    const outTxnRef = doc(store, 'transactions', outTxnId);
    const inTxnRef = doc(store, 'transactions', inTxnId);
    const ts = nowIso();

    const transferResult = await runTransaction(store, async (tx) => {
      const sSnap = await tx.get(senderRef);
      const rSnap = await tx.get(recipientRef);

      if (!sSnap.exists()) throw new Error('Sender account not found.');
      if (!rSnap.exists()) throw new Error('Recipient phone number is not registered in Brew & Bites Club.');

      const sender = sSnap.data();
      const recipient = rSnap.data();

      const senderStatus = computeMemberStatus(sender.expiresAt);
      if (senderStatus === 'FROZEN_GRACE' || senderStatus === 'EXPIRED_RESET') {
        throw new Error(`Account is ${senderStatus.replace('_', ' ')}. Transfers are disabled until counter renewal.`);
      }
      if ((sender.pointsBalance || 0) < numPoints) {
        throw new Error(`Insufficient balance. You currently have ${(sender.pointsBalance || 0).toLocaleString()} PTS.`);
      }

      const newSenderBal = sender.pointsBalance - numPoints;
      const newRecipientBal = (recipient.pointsBalance || 0) + numPoints;

      tx.update(senderRef, { pointsBalance: newSenderBal, outletId: OUTLET_ID });
      tx.update(recipientRef, { pointsBalance: newRecipientBal, outletId: OUTLET_ID });

      tx.set(outTxnRef, {
        id: outTxnId,
        outletId: OUTLET_ID,
        timestamp: ts,
        type: 'TRANSFER_OUT',
        memberId: senderId,
        memberName: sender.name,
        pointsDelta: -numPoints,
        balanceAfter: newSenderBal,
        amountSpentRM: null,
        reference: `Transferred to ${recipient.name} (${recipient.phone})`,
        performedBy: 'CUSTOMER'
      });

      tx.set(inTxnRef, {
        id: inTxnId,
        outletId: OUTLET_ID,
        timestamp: ts,
        type: 'TRANSFER_IN',
        memberId: recipientId,
        memberName: recipient.name,
        pointsDelta: numPoints,
        balanceAfter: newRecipientBal,
        amountSpentRM: null,
        reference: `Received from ${sender.name} (${sender.phone})`,
        performedBy: 'CUSTOMER'
      });

      return {
        sender: { id: senderId, ...sender, pointsBalance: newSenderBal },
        recipient: { id: recipientId, ...recipient, pointsBalance: newRecipientBal },
        points: numPoints
      };
    });

    Auth.syncCachedBalance(senderId, transferResult.sender.pointsBalance);
    return transferResult;
  },

  async getTransactions(filterMemberId = null) {
    const store = ensureDb();
    let snap;
    if (filterMemberId) {
      const norm = normalizePhone(filterMemberId);
      snap = await getDocs(query(collection(store, 'transactions'), where('memberId', '==', norm)));
    } else {
      snap = await getDocs(collection(store, 'transactions'));
    }

    const list = [];
    snap.forEach(d => {
      list.push({ id: d.id, outletId: OUTLET_ID, ...d.data() });
    });
    list.sort((a, b) => new Date(b.timestamp).getTime() - new Date(a.timestamp).getTime());
    return list;
  },

  async simulateDailyCron() {
    const store = ensureDb();
    const members = await this.getMembers();
    const batch = writeBatch(store);
    const reminders = [];
    const resetMembers = [];
    const alreadyExpired = [];
    const ts = nowIso();

    members.forEach(member => {
      const daysLeft = getDaysRemaining(member.expiresAt);
      const mRef = doc(store, 'members', member.id);

      // Expiring Members
      if (daysLeft <= 7 && daysLeft >= 0) {
        const expiryDateStr = new Date(member.expiresAt).toLocaleDateString('en-MY', {
          day: '2-digit', month: 'short', year: 'numeric'
        });
        const msg = `*Brew & Bites Artisan Cafe*\n\nHi ${member.name}, your membership expires in *${daysLeft} day${daysLeft === 1 ? '' : 's'}* (${expiryDateStr}).\n\nYou currently hold *${(member.pointsBalance || 0).toLocaleString()} PTS*. Drop by Brew & Bites (123 Jalan Ampang, KL) to renew for +180 days so your points stay active!\n\nReply RENEW or show your pass at the counter.`;

        reminders.push({
          memberId: member.id,
          memberName: member.name,
          phone: member.phone,
          waPhone: toWaMePhone(member.phone),
          daysLeft,
          points: member.pointsBalance || 0,
          message: msg
        });
        batch.update(mRef, { lastReminderSentAt: ts, outletId: OUTLET_ID });
      }

      // Expired Member Reset
      if (daysLeft < -7) {
        if ((member.pointsBalance || 0) > 0) {
          const wiped = member.pointsBalance;
          const txnId = generateId('txn');
          batch.update(mRef, {
            pointsBalance: 0,
            status: 'EXPIRED_RESET',
            outletId: OUTLET_ID
          });
          batch.set(doc(store, 'transactions', txnId), {
            id: txnId,
            outletId: OUTLET_ID,
            timestamp: ts,
            type: 'EXPIRE_RESET',
            memberId: member.id,
            memberName: member.name,
            pointsDelta: -wiped,
            balanceAfter: 0,
            amountSpentRM: null,
            reference: `Cron 10:00 AM Auto-Reset: Day 188+ Inactivity (${wiped} PTS wiped)`,
            performedBy: 'CRON'
          });
          resetMembers.push({
            memberId: member.id,
            memberName: member.name,
            wipedPoints: wiped
          });
        } else {
          alreadyExpired.push(member.name);
        }
      }
    });

    await batch.commit();
    return { executedAt: ts, reminders, resetMembers, alreadyExpired };
  },

  computeKpis(members) {
    return {
      totalMembers: members.length,
      totalPointsLiability: members.reduce((sum, m) => sum + (m.pointsBalance || 0), 0),
      expiringSoonCount: members.filter(m => m.status === 'EXPIRING_SOON').length,
      frozenGraceCount: members.filter(m => m.status === 'FROZEN_GRACE').length
    };
  }
};

// Orders Storage
const Orders = {
  async getById(orderId) {
    const store = ensureDb();
    const snap = await getDoc(doc(store, 'orders', orderId));
    if (!snap.exists()) return null;
    return { orderId: snap.id, outletId: OUTLET_ID, ...snap.data() };
  },

  async getAll() {
    const store = ensureDb();
    const snap = await getDocs(collection(store, 'orders'));
    const list = [];
    snap.forEach(d => list.push({ orderId: d.id, outletId: OUTLET_ID, ...d.data() }));
    list.sort((a, b) => new Date(b.timestamp).getTime() - new Date(a.timestamp).getTime());
    return list;
  }
};

// Table Reservations
const Reservations = {
  async create({ name, phone, date, timeSlot, pax, notes = '' }) {
    const cleanName = String(name || '').trim();
    const cleanDisplay = String(phone || '').trim();
    const norm = normalizePhone(cleanDisplay);
    const cleanDate = String(date || '').trim();
    const cleanTime = String(timeSlot || '').trim();
    const cleanPax = String(pax || '').trim();
    const cleanNotes = String(notes || '').trim();

    if (!cleanName) throw new Error('Full name is required.');
    if (!MY_MOBILE_REGEX.test(norm)) {
      throw new Error(MY_MOBILE_ERROR);
    }
    if (!cleanDate || cleanDate < getLocalTodayDateStr()) {
      throw new Error('Please choose today or a future reservation date.');
    }
    if (!cleanTime) throw new Error('Please select a time slot.');
    if (!cleanPax) throw new Error('Please select a party size.');

    const store = ensureDb();
    const sess = Auth.getSession();
    const id = generateReservationCode();
    const ts = nowIso();
    const reservationDoc = {
      id,
      outletId: OUTLET_ID,
      name: cleanName,
      phone: cleanDisplay,
      phoneNormalized: norm,
      memberId: sess ? sess.memberId : null,
      date: cleanDate,
      timeSlot: cleanTime,
      timeLabel: formatTimeSlot12h(cleanTime),
      pax: cleanPax,
      notes: cleanNotes,
      status: 'PENDING',
      createdAt: ts,
      updatedAt: ts
    };

    try {
      await setDoc(doc(store, 'reservations', id), reservationDoc);
    } catch (err) {
      if (err && (err.code === 'permission-denied' || /permission/i.test(err.message || ''))) {
        throw new Error('Unable to save reservation. Please publish the updated "reservations" Firestore rules from README.md.');
      }
      throw err;
    }

    return reservationDoc;
  },

  async getById(reservationId) {
    const cleanId = String(reservationId || '').trim();
    if (!cleanId) return null;
    const store = ensureDb();
    const snap = await getDoc(doc(store, 'reservations', cleanId));
    if (!snap.exists()) return null;
    return { id: snap.id, outletId: OUTLET_ID, ...snap.data() };
  },

  async getByPhone(phone) {
    const norm = normalizePhone(phone);
    if (!MY_MOBILE_REGEX.test(norm)) {
      throw new Error(MY_MOBILE_ERROR);
    }
    const store = ensureDb();
    const snap = await getDocs(query(collection(store, 'reservations'), where('phoneNormalized', '==', norm)));
    const todayStr = getLocalTodayDateStr();
    const list = [];
    snap.forEach(d => {
      const r = { id: d.id, outletId: OUTLET_ID, ...d.data() };
      const st = String(r.status || 'PENDING').toUpperCase();
      if (String(r.date || '') >= todayStr && st !== 'CANCELLED' && st !== 'SEATED') {
        list.push(r);
      }
    });
    list.sort((a, b) => {
      const dateCmp = String(a.date || '').localeCompare(String(b.date || ''));
      if (dateCmp !== 0) return dateCmp;
      return String(a.timeSlot || '').localeCompare(String(b.timeSlot || ''));
    });
    return list;
  },

  async getAll() {
    const store = ensureDb();
    const snap = await getDocs(collection(store, 'reservations'));
    const list = [];
    snap.forEach(d => {
      list.push({ id: d.id, outletId: OUTLET_ID, ...d.data() });
    });
    list.sort((a, b) => {
      const dateCmp = String(a.date || '').localeCompare(String(b.date || ''));
      if (dateCmp !== 0) return dateCmp;
      const timeCmp = String(a.timeSlot || '').localeCompare(String(b.timeSlot || ''));
      if (timeCmp !== 0) return timeCmp;
      return String(a.createdAt || '').localeCompare(String(b.createdAt || ''));
    });
    return list;
  },

  async updateStatus(reservationId, nextStatus, performedBy = 'STAFF') {
    const allowed = ['PENDING', 'CONFIRMED', 'SEATED', 'CANCELLED'];
    if (!allowed.includes(nextStatus)) {
      throw new Error('Invalid reservation status.');
    }
    const store = ensureDb();
    await updateDoc(doc(store, 'reservations', String(reservationId)), {
      status: nextStatus,
      updatedAt: nowIso(),
      updatedBy: performedBy,
      outletId: OUTLET_ID
    });
  },

  async delete(reservationId) {
    const store = ensureDb();
    try {
      await deleteDoc(doc(store, 'reservations', String(reservationId)));
    } catch (err) {
      if (err && (err.code === 'permission-denied' || /permission/i.test(err.message || ''))) {
        throw new Error('Deleting reservations requires Firestore rules allowing delete on "reservations".');
      }
      throw err;
    }
  }
};

// Cart Engine
const Cart = {
  get() {
    try {
      const raw = localStorage.getItem(KEYS.CART);
      return raw ? JSON.parse(raw) : [];
    } catch (e) {
      return [];
    }
  },

  save(items) {
    localStorage.setItem(KEYS.CART, JSON.stringify(items));
    this.updateNavBadges();
  },

  add(item, qty = 1) {
    const cart = this.get();
    const quantity = Math.max(1, parseInt(qty, 10) || 1);
    const catalogMatch = findCatalogItem(item.id || item.name);
    const itemId = item.id || (catalogMatch ? catalogMatch.id : item.name.toLowerCase().replace(/[^a-z0-9]/g, '-'));
    const category = item.category || (catalogMatch ? catalogMatch.category : 'food');

    const existing = cart.find(i => i.id === itemId);
    if (existing) {
      existing.quantity += quantity;
      if (!existing.category) existing.category = category;
    } else {
      cart.push({
        id: itemId,
        name: item.name,
        price: parseFloat(item.price),
        category: category,
        image: item.image || (catalogMatch ? catalogMatch.image : 'images/coffee1.jpg'),
        quantity: quantity
      });
    }

    this.save(cart);
    Toast.show(`✓ Added ${quantity}× ${item.name} to Cart`, 'View Cart →', () => {
      window.location.href = 'cart.html';
    });
  },

  updateQty(itemId, delta) {
    const cart = this.get();
    const idx = cart.findIndex(i => i.id === itemId);
    if (idx === -1) return;

    cart[idx].quantity += delta;
    if (cart[idx].quantity <= 0) {
      cart.splice(idx, 1);
    }
    this.save(cart);
    this.renderCartPage();
  },

  remove(itemId) {
    const cart = this.get().filter(i => i.id !== itemId);
    this.save(cart);
    this.renderCartPage();
  },

  clear() {
    localStorage.removeItem(KEYS.CART);
    this.updateNavBadges();
  },

  getCount() {
    return this.get().reduce((sum, item) => sum + (item.quantity || 0), 0);
  },

  getTotal() {
    return this.get().reduce((sum, item) => sum + (item.price * item.quantity), 0);
  },

  findBestEligibleDrink(items) {
    const drinks = (items || []).filter(item => {
      const cat = item.category || findCatalogItem(item.id || item.name)?.category;
      return cat === 'drink';
    });
    if (drinks.length === 0) return null;
    drinks.sort((a, b) => b.price - a.price);
    return drinks[0];
  },

  updateNavBadges() {
    const count = this.getCount();
    const links = document.querySelectorAll('a[href="cart.html"]');
    links.forEach(a => {
      if (a.closest('#hori-navi') || a.closest('.pwa-top-nav')) {
        a.innerHTML = `Cart <span class="cart-badge-count">(${count})</span>`;
      }
    });
  },

  renderCartPage() {
    const tbody = document.getElementById('cart-table-body');
    const totalEl = document.getElementById('cart-total-display');
    const checkoutBtn = document.getElementById('cart-checkout-btn');
    const emptyBox = document.getElementById('cart-empty-message');
    const tableWrapper = document.getElementById('cart-table-wrapper');
    const summaryFooter = document.getElementById('cart-summary-footer');
    const pointsPreview = document.getElementById('cart-points-preview');

    if (!tbody) return;

    const cart = this.get();
    const total = this.getTotal();

    if (cart.length === 0) {
      if (tableWrapper) tableWrapper.style.display = 'none';
      if (summaryFooter) summaryFooter.style.display = 'none';
      if (emptyBox) emptyBox.style.display = 'block';
      if (totalEl) totalEl.textContent = 'TOTAL: RM 0.00';
      return;
    }

    if (tableWrapper) tableWrapper.style.display = 'block';
    if (summaryFooter) summaryFooter.style.display = 'flex';
    if (emptyBox) emptyBox.style.display = 'none';

    tbody.innerHTML = cart.map(item => {
      const subtotal = (item.price * item.quantity).toFixed(2);
      return `
        <tr>
          <td>
            <div style="display: flex; align-items: center; gap: 14px;">
              <img src="${escapeHtml(item.image)}" alt="${escapeHtml(item.name)}" style="width: 56px; height: 56px; object-fit: cover; border: 1px solid #000; filter: grayscale(100%);">
              <div>
                <div style="font-weight: 900; text-transform: uppercase; letter-spacing: 1px; font-size: 0.85rem;">${escapeHtml(item.name)}</div>
                <div style="font-size: 0.7rem; color: #666; text-transform: uppercase;">${escapeHtml(item.category || 'item')}</div>
              </div>
            </div>
          </td>
          <td>
            <div class="cart-qty-stepper">
              <button type="button" class="cart-qty-btn" onclick="BNB.Cart.updateQty('${item.id}', -1)" aria-label="Decrease quantity">−</button>
              <span class="cart-qty-val">${item.quantity}</span>
              <button type="button" class="cart-qty-btn" onclick="BNB.Cart.updateQty('${item.id}', 1)" aria-label="Increase quantity">+</button>
            </div>
          </td>
          <td>RM ${item.price.toFixed(2)}</td>
          <td style="font-weight: 900;">RM ${subtotal}</td>
          <td style="text-align: right;">
            <button type="button" class="cart-remove-btn" onclick="BNB.Cart.remove('${item.id}')" title="Remove item">&times;</button>
          </td>
        </tr>
      `;
    }).join('');

    if (totalEl) totalEl.textContent = `TOTAL: RM ${total.toFixed(2)}`;
    if (checkoutBtn) {
      checkoutBtn.style.pointerEvents = 'auto';
      checkoutBtn.style.opacity = '1';
    }
    if (pointsPreview) {
      const pts = Math.round(total * 10);
      const session = Auth.getSession();
      pointsPreview.innerHTML = session
        ? `Signed in as <b>${escapeHtml(session.name)}</b> — this order earns <b>+${pts.toLocaleString()} PTS</b>`
        : `<a href="login.html" style="color: #000; text-decoration: underline;">Sign in to Brew &amp; Bites Club</a> to earn <b>+${pts.toLocaleString()} PTS</b> on this order.`;
    }
  }
};

// Auth Session Manager
const Auth = {
  getSession() {
    try {
      const raw = localStorage.getItem(KEYS.SESSION);
      return raw ? JSON.parse(raw) : null;
    } catch (e) {
      return null;
    }
  },

  setSession(member) {
    const sess = {
      memberId: member.id || normalizePhone(member.phone),
      outletId: OUTLET_ID,
      phone: member.phone,
      name: member.name,
      pointsBalance: member.pointsBalance || 0,
      loggedInAt: nowIso()
    };
    localStorage.setItem(KEYS.SESSION, JSON.stringify(sess));
    this.updateNavUserState();
    return sess;
  },

  syncCachedBalance(memberId, newBalance) {
    const sess = this.getSession();
    if (sess && normalizePhone(sess.memberId) === normalizePhone(memberId)) {
      sess.pointsBalance = newBalance;
      localStorage.setItem(KEYS.SESSION, JSON.stringify(sess));
      this.updateNavUserState();
    }
  },

  async refreshActiveSession() {
    const sess = this.getSession();
    if (!sess || !configured) return null;
    try {
      const member = await Loyalty.getMemberById(sess.memberId);
      if (member) {
        this.setSession(member);
        return member;
      }
      localStorage.removeItem(KEYS.SESSION);
      this.updateNavUserState();
      return null;
    } catch (e) {
      return null;
    }
  },

  logout(redirectUrl = 'login.html') {
    localStorage.removeItem(KEYS.SESSION);
    this.updateNavUserState();
    if (redirectUrl) {
      window.location.href = redirectUrl;
    }
  },

  updateNavUserState() {
    const sess = this.getSession();
    const loginLinks = document.querySelectorAll('#hori-navi a[href="login.html"], #hori-navi a[data-nav-auth="true"]');

    loginLinks.forEach(a => {
      a.setAttribute('data-nav-auth', 'true');
      if (sess) {
        const firstName = (sess.name || 'MEMBER').split(' ')[0].toUpperCase();
        const pts = Number(sess.pointsBalance || 0).toLocaleString();
        a.href = 'member.html';
        a.innerHTML = `<span class="nav-member-badge">${escapeHtml(firstName)} · ${pts} PTS</span>`;
      } else {
        a.href = 'login.html';
        a.textContent = 'Sign In';
      }
    });
  }
};

// Checkout Flow
const Checkout = {
  initCheckoutPage() {
    const summaryList = document.getElementById('checkout-items-summary');
    const totalEl = document.getElementById('checkout-total-summary');
    const ptsEl = document.getElementById('checkout-points-summary');
    const form = document.getElementById('checkout-form');
    const nameInput = document.getElementById('checkout-name');
    const phoneInput = document.getElementById('checkout-phone');

    const cart = Cart.get();
    if (cart.length === 0) {
      if (summaryList) {
        summaryList.innerHTML = `<p style="color: #666; font-size: 0.85rem;">Your cart is empty. <a href="products.html" style="color: #000; font-weight: 700;">Return to Menu →</a></p>`;
      }
      if (form) {
        const submitBtn = form.querySelector('input[type="submit"]');
        if (submitBtn) {
          submitBtn.disabled = true;
          submitBtn.value = 'Cart is Empty';
        }
      }
      return;
    }

    const sess = Auth.getSession();
    if (sess) {
      if (nameInput && !nameInput.value) nameInput.value = sess.name;
      if (phoneInput && !phoneInput.value) phoneInput.value = sess.phone;
    }

    const subtotal = Cart.getTotal();

    if (summaryList) {
      summaryList.innerHTML = cart.map(item => `
        <div style="display: flex; justify-content: space-between; font-size: 0.85rem; padding: 8px 0; border-bottom: 1px solid #eee;">
          <span><b>${item.quantity}×</b> ${escapeHtml(item.name)}</span>
          <span>RM ${(item.price * item.quantity).toFixed(2)}</span>
        </div>
      `).join('');
    }

    if (totalEl) totalEl.textContent = `RM ${subtotal.toFixed(2)}`;
    if (ptsEl) {
      ptsEl.textContent = sess
        ? `Member Perks: Earns +${Math.round(subtotal * 10).toLocaleString()} PTS (RM 1 = 10 PTS)`
        : `Sign in to earn +${Math.round(subtotal * 10).toLocaleString()} PTS on this order`;
    }

    if (form) {
      form.onsubmit = (e) => {
        e.preventDefault();
        const draft = {
          outletId: OUTLET_ID,
          items: cart,
          subtotal: subtotal,
          receiver: {
            name: (document.getElementById('checkout-name')?.value || 'Guest').trim(),
            phone: (document.getElementById('checkout-phone')?.value || '').trim(),
            address: (document.getElementById('checkout-address')?.value || '').trim(),
            paymentMethod: document.getElementById('checkout-payment-method')?.value || 'Credit / Debit Card'
          },
          timestamp: nowIso()
        };
        localStorage.setItem(KEYS.ACTIVE_ORDER, JSON.stringify(draft));
        window.location.href = 'payment.html';
      };
    }
  },

  async initPaymentPage() {
    showConfigBanner();

    const draftRaw = localStorage.getItem(KEYS.ACTIVE_ORDER);
    const draft = draftRaw ? JSON.parse(draftRaw) : null;
    const items = (draft && draft.items && draft.items.length > 0) ? draft.items : Cart.get();
    const baseSubtotal = items.reduce((s, i) => s + (i.price * i.quantity), 0);

    if (items.length === 0 || baseSubtotal <= 0) {
      window.location.href = 'cart.html';
      return;
    }

    const summaryEl = document.getElementById('payment-order-items');
    const totalEl = document.getElementById('payment-total-due');
    const discountRow = document.getElementById('payment-discount-row');
    const discountAmountEl = document.getElementById('payment-discount-amount');
    const ptsEarnEl = document.getElementById('payment-points-earn');
    const voucherBox = document.getElementById('payment-voucher-box');
    const voucherCheckbox = document.getElementById('apply-voucher-checkbox');
    const voucherLabelText = document.getElementById('apply-voucher-label-text');
    const voucherHint = document.getElementById('apply-voucher-hint');

    if (summaryEl) {
      summaryEl.innerHTML = items.map(i => `
        <div style="display: flex; justify-content: space-between; font-size: 0.8rem; margin-bottom: 4px; color: #444;">
          <span>${i.quantity}× ${escapeHtml(i.name)}</span>
          <span>RM ${(i.price * i.quantity).toFixed(2)}</span>
        </div>
      `).join('');
    }

    let member = null;
    let eligibleVoucher = null;
    let eligibleDrink = null;

    if (configured && Auth.getSession()) {
      try {
        member = await Auth.refreshActiveSession();
        if (member) {
          const status = computeMemberStatus(member.expiresAt);
          const isLocked = status === 'FROZEN_GRACE' || status === 'EXPIRED_RESET';
          const storedVouchers = await Loyalty.getAvailableStoredVouchers(member.id);

          if (storedVouchers.length > 0 && voucherBox) {
            eligibleVoucher = storedVouchers[0];
            eligibleDrink = Cart.findBestEligibleDrink(items);
            voucherBox.style.display = 'block';

            if (isLocked) {
              if (voucherCheckbox) voucherCheckbox.disabled = true;
              if (voucherLabelText) voucherLabelText.textContent = `Free Drink Voucher Available (${storedVouchers.length} in wallet)`;
              if (voucherHint) voucherHint.textContent = `Account is ${status.replace('_', ' ')} — renew at counter to unlock vouchers.`;
            } else if (eligibleDrink) {
              if (voucherCheckbox) voucherCheckbox.disabled = false;
              if (voucherLabelText) voucherLabelText.textContent = `Apply Free Drink Voucher (−RM ${eligibleDrink.price.toFixed(2)} for 1× ${eligibleDrink.name})`;
              if (voucherHint) voucherHint.textContent = `${storedVouchers.length} unused voucher(s) in wallet · Marked redeemed upon payment.`;
            } else {
              if (voucherCheckbox) voucherCheckbox.disabled = true;
              if (voucherLabelText) voucherLabelText.textContent = `Free Drink Voucher Available (${storedVouchers.length} in wallet)`;
              if (voucherHint) voucherHint.textContent = `Add any drink (Espresso, Caramel Macchiato, or Matcha Latte) to cart to apply this voucher.`;
            }
          }
        }
      } catch (err) {
        console.warn('Could not load member vouchers:', err.message);
      }
    }

    const recalcTotals = () => {
      const applyVoucher = Boolean(voucherCheckbox && voucherCheckbox.checked && eligibleVoucher && eligibleDrink);
      const discount = applyVoucher ? eligibleDrink.price : 0;
      const finalTotal = Math.max(0, baseSubtotal - discount);

      if (discountRow) discountRow.style.display = applyVoucher ? 'flex' : 'none';
      if (discountAmountEl) discountAmountEl.textContent = `-RM ${discount.toFixed(2)}`;
      if (totalEl) totalEl.textContent = `TOTAL DUE: RM ${finalTotal.toFixed(2)}`;

      if (ptsEarnEl) {
        const pts = Math.round(finalTotal * 10);
        ptsEarnEl.innerHTML = member
          ? `Member <b>${escapeHtml(member.name)}</b> will earn <b>+${pts.toLocaleString()} PTS</b> (RM 1 = 10 PTS)`
          : `Checkout as Guest · <a href="login.html" style="color: #000;">Sign in</a> to earn +${pts.toLocaleString()} PTS`;
      }
      return { applyVoucher, discount, finalTotal };
    };

    if (voucherCheckbox) voucherCheckbox.onchange = recalcTotals;
    recalcTotals();

    const autofillBtn = document.getElementById('btn-autofill-card');
    if (autofillBtn) {
      autofillBtn.onclick = () => {
        const nameF = document.getElementById('pay-card-name');
        const numF = document.getElementById('pay-card-number');
        const expF = document.getElementById('pay-card-expiry');
        const cvvF = document.getElementById('pay-card-cvv');
        if (nameF) nameF.value = (member ? member.name : (draft?.receiver?.name || 'CUSTOMER')).toUpperCase();
        if (numF) numF.value = '4111 2222 3333 4444';
        if (expF) expF.value = '12/28';
        if (cvvF) cvvF.value = '888';
      };
    }

    const form = document.getElementById('payment-form');
    if (form) {
      form.onsubmit = async (e) => {
        e.preventDefault();
        const submitBtn = form.querySelector('input[type="submit"]');
        const { applyVoucher, discount, finalTotal } = recalcTotals();
        const orderId = 'BB-' + Math.floor(10000 + Math.random() * 90000);

        await withButtonLoading(submitBtn, 'PROCESSING ORDER...', async () => {
          try {
            const store = ensureDb();
            const ts = nowIso();
            let pointsAwarded = 0;
            let voucherRecord = null;

            await runTransaction(store, async (tx) => {
              let mSnap = null;
              let memberRef = null;
              if (member) {
                memberRef = doc(store, 'members', member.id);
                mSnap = await tx.get(memberRef);
              }

              let vSnap = null;
              let voucherRef = null;
              if (applyVoucher && eligibleVoucher && eligibleDrink) {
                voucherRef = doc(store, 'vouchers', eligibleVoucher.id);
                vSnap = await tx.get(voucherRef);
                if (!vSnap.exists() || vSnap.data().status !== 'STORED') {
                  throw new Error('Selected Free Drink Voucher is no longer available.');
                }
              }

              let runningBal = mSnap && mSnap.exists() ? (mSnap.data().pointsBalance || 0) : 0;
              let runningLifetime = mSnap && mSnap.exists() ? (mSnap.data().lifetimePoints || 0) : 0;
              const memberName = mSnap && mSnap.exists() ? mSnap.data().name : (draft?.receiver?.name || 'Guest');

              if (vSnap && voucherRef) {
                const vchTxnId = generateId('txn') + '_vch';
                tx.update(voucherRef, {
                  status: 'REDEEMED',
                  redeemedAt: ts,
                  redeemedOrderId: orderId,
                  outletId: OUTLET_ID
                });
                tx.set(doc(store, 'transactions', vchTxnId), {
                  id: vchTxnId,
                  outletId: OUTLET_ID,
                  timestamp: ts,
                  type: 'BURN_TICKET',
                  memberId: member.id,
                  memberName: memberName,
                  pointsDelta: 0,
                  balanceAfter: runningBal,
                  amountSpentRM: -Number(discount),
                  reference: `Applied Free Drink Voucher on Order #${orderId} (${eligibleDrink.name}, -RM ${Number(discount).toFixed(2)})`,
                  performedBy: 'CUSTOMER'
                });
                voucherRecord = {
                  voucherId: eligibleVoucher.id,
                  drinkName: eligibleDrink.name,
                  discountRM: discount
                };
              }

              if (mSnap && mSnap.exists() && finalTotal > 0) {
                pointsAwarded = Math.round(finalTotal * 10);
                runningBal += pointsAwarded;
                runningLifetime += pointsAwarded;

                tx.update(memberRef, {
                  pointsBalance: runningBal,
                  lifetimePoints: runningLifetime,
                  outletId: OUTLET_ID
                });

                const earnTxnId = generateId('txn') + '_earn';
                tx.set(doc(store, 'transactions', earnTxnId), {
                  id: earnTxnId,
                  outletId: OUTLET_ID,
                  timestamp: ts,
                  type: 'EARN',
                  memberId: member.id,
                  memberName: memberName,
                  pointsDelta: pointsAwarded,
                  balanceAfter: runningBal,
                  amountSpentRM: Number(finalTotal),
                  reference: `Online Order #${orderId} (RM ${Number(finalTotal).toFixed(2)})`,
                  performedBy: 'CUSTOMER'
                });
              }

              tx.set(doc(store, 'orders', orderId), {
                orderId: orderId,
                outletId: OUTLET_ID,
                timestamp: ts,
                items: items,
                subtotalRM: baseSubtotal,
                discountRM: discount,
                finalTotalRM: finalTotal,
                voucherApplied: voucherRecord,
                receiver: draft ? draft.receiver : null,
                memberId: member ? member.id : null,
                memberName: member ? member.name : 'Guest',
                pointsAwarded: pointsAwarded
              });
            });

            if (member) {
              const refreshed = await Loyalty.getMemberById(member.id);
              if (refreshed) Auth.setSession(refreshed);
            }

            localStorage.removeItem(KEYS.ACTIVE_ORDER);
            Cart.clear();
            window.location.href = `rating.html?orderId=${encodeURIComponent(orderId)}`;
          } catch (err) {
            alert(err.message || 'Unable to process payment. Please check your Firebase configuration.');
          }
        });
      };
    }
  },

  async initRatingPage() {
    const params = new URLSearchParams(window.location.search);
    const orderId = params.get('orderId');
    const receiptBox = document.getElementById('rating-order-receipt');

    if (!receiptBox || !orderId) return;

    receiptBox.style.display = 'block';
    const idEl = document.getElementById('receipt-order-id');
    const totalEl = document.getElementById('receipt-order-total');
    const voucherEl = document.getElementById('receipt-voucher-used');
    const ptsEl = document.getElementById('receipt-points-awarded');

    if (idEl) idEl.textContent = '#' + orderId;

    if (!configured) return;

    try {
      const order = await Orders.getById(orderId);
      if (order) {
        if (totalEl) totalEl.textContent = `RM ${Number(order.finalTotalRM).toFixed(2)}`;
        if (voucherEl && order.voucherApplied) {
          voucherEl.style.display = 'block';
          voucherEl.textContent = `✓ Free Drink Voucher Applied: −RM ${Number(order.voucherApplied.discountRM).toFixed(2)} (${order.voucherApplied.drinkName})`;
        }
        if (ptsEl) {
          if (order.pointsAwarded > 0) {
            ptsEl.style.display = 'block';
            ptsEl.innerHTML = `★ <b>+${order.pointsAwarded.toLocaleString()} PTS</b> credited to ${escapeHtml(order.memberName)}'s Club Pass!`;
          } else if (order.memberId) {
            ptsEl.style.display = 'block';
            ptsEl.textContent = `Order recorded on ${order.memberName}'s account.`;
          }
        }
      }
    } catch (err) {
      console.warn('Could not load order receipt from Firestore:', err.message);
    }
  }
};

// Auth and Pages
const Pages = {
  reservationWatchUnsub: null,
  reservationPollTimer: null,
  reservationVisibilityHandler: null,

  initLoginPage() {
    showConfigBanner();
    const form = document.getElementById('page-login-form');
    const errEl = document.getElementById('page-login-error');

    if (form) {
      form.onsubmit = async (e) => {
        e.preventDefault();
        if (errEl) errEl.style.display = 'none';

        const phone = document.getElementById('page-login-phone').value;
        const pin = document.getElementById('page-login-pin').value;
        const submitBtn = form.querySelector('input[type="submit"]');

        await withButtonLoading(submitBtn, 'SIGNING IN...', async () => {
          try {
            const staffRes = await StaffDB.authenticate(phone, pin);
            if (staffRes.success) {
              const staff = staffRes.staff;
              StaffPortal.saveSession({
                id: staff.id,
                role: staff.role,
                staffName: staff.name,
                phone: staff.phone,
                outletId: OUTLET_ID,
                loggedInAt: nowIso()
              });
              Toast.show(`✓ Unlocked as ${staff.name} (${staff.role})`);
              setTimeout(() => { window.location.href = 'staff.html'; }, 350);
              return;
            }

            const res = await Loyalty.authenticate(phone, pin);
            if (!res.success) {
              const staffHint = /locked|Incorrect PIN|deactivated/i.test(staffRes.error || '');
              const msg = (staffHint && res.error === 'Phone number not registered with Brew & Bites Club.')
                ? staffRes.error
                : res.error;
              if (errEl) {
                errEl.textContent = msg;
                errEl.style.display = 'block';
              }
              return;
            }
            Auth.setSession(res.member);
            Toast.show(`Welcome back, ${res.member.name}!`);
            const params = new URLSearchParams(window.location.search);
            const next = params.get('redirect') || 'member.html';
            setTimeout(() => { window.location.href = next; }, 350);
          } catch (err) {
            if (errEl) {
              errEl.textContent = err.message;
              errEl.style.display = 'block';
            }
          }
        });
      };
    }
  },

  initRegisterPage() {
    showConfigBanner();
    const form = document.getElementById('page-register-form');
    const errEl = document.getElementById('page-register-error');

    if (form) {
      form.onsubmit = async (e) => {
        e.preventDefault();
        if (errEl) errEl.style.display = 'none';

        const name = document.getElementById('page-reg-name').value;
        const phone = document.getElementById('page-reg-phone').value;
        const dob = document.getElementById('page-reg-dob').value;
        const pin = document.getElementById('page-reg-pin').value;
        const submitBtn = form.querySelector('input[type="submit"]');

        await withButtonLoading(submitBtn, 'CREATING PASS...', async () => {
          try {
            const member = await Loyalty.createMember({ name, phone, dob, pin, performedBy: 'CUSTOMER' });
            Auth.setSession(member);
            Toast.show(`Welcome to Brew & Bites Club, ${member.name}!`);
            setTimeout(() => { window.location.href = 'member.html'; }, 350);
          } catch (err) {
            if (errEl) {
              errEl.textContent = err.message;
              errEl.style.display = 'block';
            }
          }
        });
      };
    }
  },

  async initDashboardPage() {
    showConfigBanner();
    const titleEl = document.getElementById('dash-welcome-title');
    const statusEl = document.getElementById('dash-member-status');
    const pointsEl = document.getElementById('dash-points-summary');
    const logoutLink = document.getElementById('dash-logout-link');

    if (logoutLink) {
      logoutLink.onclick = (e) => {
        e.preventDefault();
        Auth.logout('index.html');
      };
    }

    const sess = Auth.getSession();
    if (!sess) {
      if (titleEl) titleEl.textContent = 'BREW & BITES CLUB';
      if (statusEl) statusEl.textContent = 'SIGN IN TO ACCESS YOUR DIGITAL PASS & REWARDS';
      if (pointsEl) pointsEl.innerHTML = `<a href="login.html" style="color: #000; font-weight: 700;">Sign in with Phone &amp; 4-Digit PIN →</a>`;
      return;
    }

    if (titleEl) titleEl.textContent = `WELCOME BACK, ${sess.name.toUpperCase()}`;
    if (!configured) return;

    try {
      const member = await Auth.refreshActiveSession();
      if (member) {
        const daysLeft = getDaysRemaining(member.expiresAt);
        const vouchers = await Loyalty.getAvailableStoredVouchers(member.id);
        if (statusEl) {
          statusEl.textContent = `MEMBER STATUS: ${member.status.replace('_', ' ')} (${daysLeft >= 0 ? daysLeft + ' DAYS LEFT' : Math.abs(daysLeft) + ' DAYS OVERDUE'})`;
        }
        if (pointsEl) {
          pointsEl.innerHTML = `Balance: <b>${member.pointsBalance.toLocaleString()} PTS</b> · Stored Drink Vouchers: <b>${vouchers.length}</b>`;
        }
      }
    } catch (err) {
      console.warn('Dashboard sync error:', err.message);
    }
  },

  populateReserveDefaults() {
    const todayStr = getLocalTodayDateStr();
    const dateEl = document.getElementById('reserve-date');
    if (dateEl) {
      dateEl.min = todayStr;
      if (!dateEl.value || dateEl.value < todayStr) {
        dateEl.value = todayStr;
      }
    }

    const sess = Auth.getSession();
    if (sess) {
      const nameEl = document.getElementById('reserve-name');
      const phoneEl = document.getElementById('reserve-phone');
      const lookupPhoneEl = document.getElementById('reserve-lookup-phone');
      if (nameEl && !nameEl.value && sess.name) nameEl.value = sess.name;
      if (phoneEl && !phoneEl.value && sess.phone) phoneEl.value = sess.phone;
      if (lookupPhoneEl && !lookupPhoneEl.value && sess.phone) lookupPhoneEl.value = sess.phone;
    }
  },

  renderReserveConfirmation(booking) {
    const setEl = (id, val) => { const el = document.getElementById(id); if (el) el.textContent = val; };
    setEl('reserve-confirm-code', booking.id);
    setEl('reserve-confirm-name', booking.name || 'Guest');
    setEl('reserve-confirm-phone', booking.phone || '');
    setEl('reserve-confirm-date', booking.date || '');
    setEl('reserve-confirm-time', booking.timeLabel || formatTimeSlot12h(booking.timeSlot));
    setEl('reserve-confirm-pax', `${booking.pax} Pax`);
    setEl('reserve-confirm-notes', booking.notes || 'None');

    const badge = document.getElementById('reserve-confirm-status-badge');
    const st = String(booking.status || 'PENDING').toUpperCase();
    if (badge) {
      if (st === 'CONFIRMED') {
        badge.textContent = 'CONFIRMED';
        badge.style.background = '#e8f5e9';
        badge.style.color = '#1b5e20';
        badge.style.borderColor = '#2e7d32';
      } else if (st === 'SEATED') {
        badge.textContent = 'SEATED';
        badge.style.background = '#000000';
        badge.style.color = '#ffffff';
        badge.style.borderColor = '#000000';
      } else if (st === 'CANCELLED') {
        badge.textContent = 'CANCELLED';
        badge.style.background = '#fef2f2';
        badge.style.color = '#b91c1c';
        badge.style.borderColor = '#b91c1c';
      } else {
        badge.textContent = 'PENDING CONFIRMATION';
        badge.style.background = '#fff7ed';
        badge.style.color = '#9a3412';
        badge.style.borderColor = '#9a3412';
      }
    }

    this.updateNotifyBookingButton(st);

    const formCard = document.getElementById('reserve-form-card');
    const confirmCard = document.getElementById('reserve-confirmation-card');
    if (formCard) formCard.style.display = 'none';
    if (confirmCard) confirmCard.style.display = 'block';
  },

  // Live Booking Status
  updateNotifyBookingButton(status = 'PENDING') {
    const btn = document.getElementById('btn-notify-booking');
    if (!btn) return;
    const isPending = String(status || '').toUpperCase() === 'PENDING';
    const canAsk = typeof window !== 'undefined' && 'Notification' in window && Notification.permission === 'default';
    btn.style.display = isPending && canAsk ? 'inline-flex' : 'none';
  },

  async enableBookingNotifications() {
    if (typeof window === 'undefined' || !('Notification' in window)) return;
    try {
      const perm = await Notification.requestPermission();
      if (perm === 'granted') {
        const btn = document.getElementById('btn-notify-booking');
        if (btn) btn.style.display = 'none';
        Toast.show('✓ Notifications enabled — we will alert you when confirmed.');
      } else if (perm === 'denied') {
        const btn = document.getElementById('btn-notify-booking');
        if (btn) btn.style.display = 'none';
        Toast.show('Browser notifications were blocked.');
      }
    } catch (_) {}
  },

  stopReservationFallback() {
    if (this.reservationPollTimer) {
      clearInterval(this.reservationPollTimer);
      this.reservationPollTimer = null;
    }
    if (this.reservationVisibilityHandler) {
      document.removeEventListener('visibilitychange', this.reservationVisibilityHandler);
      this.reservationVisibilityHandler = null;
    }
  },

  stopReservationWatch() {
    if (typeof this.reservationWatchUnsub === 'function') {
      this.reservationWatchUnsub();
    }
    this.reservationWatchUnsub = null;
    this.stopReservationFallback();
  },

  applyLiveReservationUpdate(live, prevStatusRef) {
    if (!live) return;
    const nextStatus = String(live.status || 'PENDING').toUpperCase();
    this.renderReserveConfirmation(live);

    if (prevStatusRef.value === 'PENDING' && nextStatus === 'CONFIRMED') {
      Toast.show(`✓ Your table reservation ${live.id} is CONFIRMED!`);
      if (typeof window !== 'undefined' && 'Notification' in window && Notification.permission === 'granted') {
        try {
          new Notification('Brew & Bites — Table Confirmed', {
            body: 'Booking ' + live.id + ' for ' + live.pax + ' Pax at ' + (live.timeLabel || live.timeSlot) + ' is confirmed!'
          });
        } catch (_) {}
      }
    }

    prevStatusRef.value = nextStatus;
    if (nextStatus !== 'PENDING') {
      this.stopReservationFallback();
    }
  },

  watchReservationStatus(bookingId, initialStatus = 'PENDING') {
    this.stopReservationWatch();
    if (!configured || !bookingId) return;

    const cleanId = String(bookingId);
    const prevStatusRef = { value: String(initialStatus || 'PENDING').toUpperCase() };

    this.reservationWatchUnsub = onSnapshot(
      doc(ensureDb(), 'reservations', cleanId),
      (snap) => {
        if (!snap.exists()) {
          this.stopReservationWatch();
          localStorage.removeItem(KEYS.LAST_RESERVATION);
          return;
        }
        const live = { id: snap.id, outletId: OUTLET_ID, ...snap.data() };
        this.applyLiveReservationUpdate(live, prevStatusRef);
      },
      () => {}
    );

    if (prevStatusRef.value === 'PENDING') {
      let isChecking = false;
      const pollLatestStatus = async () => {
        if (isChecking || document.visibilityState !== 'visible' || prevStatusRef.value !== 'PENDING') return;
        isChecking = true;
        try {
          const live = await Reservations.getById(cleanId);
          if (!live) {
            this.stopReservationWatch();
            localStorage.removeItem(KEYS.LAST_RESERVATION);
            return;
          }
          this.applyLiveReservationUpdate(live, prevStatusRef);
        } catch (_) {
        } finally {
          isChecking = false;
        }
      };

      this.reservationVisibilityHandler = () => {
        if (document.visibilityState === 'visible') {
          pollLatestStatus();
        }
      };
      document.addEventListener('visibilitychange', this.reservationVisibilityHandler);
      this.reservationPollTimer = setInterval(() => {
        if (document.visibilityState === 'visible') {
          pollLatestStatus();
        }
      }, 10000);
    }
  },

  async copyReservationCode(explicitCode = null) {
    const code = explicitCode || (document.getElementById('reserve-confirm-code')?.textContent || '').trim();
    if (!code) return;
    try {
      if (navigator.clipboard && navigator.clipboard.writeText) {
        await navigator.clipboard.writeText(code);
      } else {
        throw new Error('Clipboard API unavailable');
      }
    } catch (_) {
      const ta = document.createElement('textarea');
      ta.value = code;
      ta.style.position = 'fixed';
      ta.style.opacity = '0';
      document.body.appendChild(ta);
      ta.select();
      try { document.execCommand('copy'); } catch (__) {}
      document.body.removeChild(ta);
    }
    Toast.show(`✓ Copied booking code ${code}`);
  },

  async initReservePage() {
    showConfigBanner();
    const form = document.getElementById('reserve-form');
    const errEl = document.getElementById('reserve-error');
    const lookupForm = document.getElementById('reserve-lookup-form');
    const lookupErrEl = document.getElementById('reserve-lookup-error');
    const lookupResultsEl = document.getElementById('reserve-lookup-results');

    this.populateReserveDefaults();

    if (form) {
      form.onsubmit = async (e) => {
        e.preventDefault();
        if (errEl) errEl.style.display = 'none';

        const name = document.getElementById('reserve-name').value;
        const phone = document.getElementById('reserve-phone').value;
        const date = document.getElementById('reserve-date').value;
        const timeSlot = document.getElementById('reserve-time').value;
        const pax = document.getElementById('reserve-pax').value;
        const notes = document.getElementById('reserve-notes').value;
        const submitBtn = form.querySelector('input[type="submit"]');

        await withButtonLoading(submitBtn, 'BOOKING TABLE...', async () => {
          try {
            const booking = await Reservations.create({ name, phone, date, timeSlot, pax, notes });
            localStorage.setItem(KEYS.LAST_RESERVATION, JSON.stringify({
              id: booking.id,
              phoneNormalized: booking.phoneNormalized,
              date: booking.date
            }));
            this.renderReserveConfirmation(booking);
            this.watchReservationStatus(booking.id, booking.status);
            Toast.show(`✓ Table reservation ${booking.id} submitted!`);
          } catch (err) {
            if (errEl) {
              errEl.textContent = err.message;
              errEl.style.display = 'block';
            }
          }
        });
      };
    }

    if (lookupForm) {
      lookupForm.onsubmit = async (e) => {
        e.preventDefault();
        if (lookupErrEl) lookupErrEl.style.display = 'none';
        if (lookupResultsEl) lookupResultsEl.innerHTML = '';

        const phone = document.getElementById('reserve-lookup-phone').value;
        const submitBtn = lookupForm.querySelector('input[type="submit"]');

        await withButtonLoading(submitBtn, 'SEARCHING...', async () => {
          try {
            const matches = await Reservations.getByPhone(phone);
            if (!lookupResultsEl) return;
            if (matches.length === 0) {
              lookupResultsEl.innerHTML = `<div style="padding: 14px; border: 1px solid #d4d4d4; background: #fafafa; font-size: 0.78rem; color: #595959;">No active upcoming reservations found for this phone number.</div>`;
              return;
            }
            lookupResultsEl.innerHTML = matches.map(r => {
              const st = String(r.status || 'PENDING').toUpperCase();
              const isConfirmed = st === 'CONFIRMED';
              const badgeStyle = isConfirmed
                ? 'background: #e8f5e9; color: #1b5e20; border-color: #2e7d32;'
                : 'background: #fff7ed; color: #9a3412; border-color: #9a3412;';
              const badgeText = isConfirmed ? 'CONFIRMED' : 'PENDING CONFIRMATION';
              const timeLbl = r.timeLabel || formatTimeSlot12h(r.timeSlot);
              return `
                <div style="border: 1px solid #000; padding: 14px; margin-bottom: 10px; background: #fff;">
                  <div style="display: flex; justify-content: space-between; align-items: center; gap: 8px; flex-wrap: wrap; margin-bottom: 8px;">
                    <span style="font-weight: 900; font-size: 1rem; letter-spacing: 2px; font-variant-numeric: tabular-nums;">${escapeHtml(r.id)}</span>
                    <span style="display: inline-block; border: 1px solid; padding: 2px 8px; font-size: 0.62rem; font-weight: 900; letter-spacing: 1px; ${badgeStyle}">${badgeText}</span>
                  </div>
                  <div style="font-size: 0.8rem; color: #333; line-height: 1.6;">
                    <div><b>${escapeHtml(r.date)}</b> · <b>${escapeHtml(timeLbl)}</b> · ${escapeHtml(r.pax)} Pax</div>
                    ${r.notes ? `<div style="color: #595959;">Notes: ${escapeHtml(r.notes)}</div>` : ''}
                  </div>
                  <div style="margin-top: 10px;">
                    <button type="button" class="quick-add-btn" style="padding: 6px 12px; min-height: 34px; font-size: 0.68rem;" onclick="BNB.Pages.copyReservationCode('${escapeHtml(r.id)}')">Copy Code</button>
                  </div>
                </div>
              `;
            }).join('');
          } catch (err) {
            if (lookupErrEl) {
              lookupErrEl.textContent = err.message;
              lookupErrEl.style.display = 'block';
            }
          }
        });
      };
    }

    // Restore Active Booking
    if (configured) {
      try {
        const rawLast = localStorage.getItem(KEYS.LAST_RESERVATION);
        const savedLast = rawLast ? JSON.parse(rawLast) : null;
        if (savedLast && savedLast.id) {
          const live = await Reservations.getById(savedLast.id);
          const todayStr = getLocalTodayDateStr();
          const st = live ? String(live.status || 'PENDING').toUpperCase() : '';
          if (live && String(live.date || '') >= todayStr && st !== 'CANCELLED' && st !== 'SEATED') {
            this.renderReserveConfirmation(live);
            this.watchReservationStatus(live.id, st);
          } else {
            localStorage.removeItem(KEYS.LAST_RESERVATION);
          }
        }
      } catch (_) {}
    }
  },

  resetReserveForm() {
    this.stopReservationWatch();
    this.updateNotifyBookingButton('');
    const form = document.getElementById('reserve-form');
    const errEl = document.getElementById('reserve-error');
    const formCard = document.getElementById('reserve-form-card');
    const confirmCard = document.getElementById('reserve-confirmation-card');

    if (form) form.reset();
    if (errEl) errEl.style.display = 'none';
    if (confirmCard) confirmCard.style.display = 'none';
    if (formCard) formCard.style.display = 'block';
    this.populateReserveDefaults();
  }
};

// Catalog UI
const CatalogUI = {
  initProductDetailPages() {
    const form = document.querySelector('form[action="cart.html"]');
    if (!form) return;

    form.onsubmit = (e) => {
      e.preventDefault();
      const h1 = document.querySelector('h1');
      const name = h1 ? h1.textContent.trim() : 'Artisan Item';
      const priceDiv = Array.from(document.querySelectorAll('div')).find(d => /^RM\s*[\d.]+$/i.test(d.textContent.trim()));
      const match = priceDiv ? priceDiv.textContent.match(/RM\s*([\d.]+)/i) : null;
      const catalogMatch = findCatalogItem(name);
      const price = match ? parseFloat(match[1]) : (catalogMatch ? catalogMatch.price : 12.00);

      const img = document.querySelector('img[src*="images/"]');
      const image = img ? img.getAttribute('src') : (catalogMatch ? catalogMatch.image : 'images/coffee1.jpg');

      const qtyInput = form.querySelector('input[type="number"]');
      const qty = qtyInput ? parseInt(qtyInput.value, 10) : 1;

      Cart.add({
        id: catalogMatch ? catalogMatch.id : name.toLowerCase().replace(/[^a-z0-9]/g, '-'),
        name: name,
        price: price,
        category: catalogMatch ? catalogMatch.category : 'food',
        image: image
      }, qty);
    };
  },

  initMenuQuickAdd() {
    const cards = document.querySelectorAll('.menu-item');
    cards.forEach(card => {
      if (card.querySelector('.quick-add-btn')) return;

      const titleEl = card.querySelector('h4');
      const priceEl = card.querySelector('p');
      const imgEl = card.querySelector('img');
      const viewBtn = card.querySelector('.view-btn');

      if (!titleEl || !viewBtn) return;

      const name = titleEl.textContent.trim();
      const catalogMatch = findCatalogItem(name);
      const priceMatch = priceEl ? priceEl.textContent.match(/RM\s*([\d.]+)/i) : null;
      const price = priceMatch ? parseFloat(priceMatch[1]) : (catalogMatch ? catalogMatch.price : 12.00);
      const image = imgEl ? imgEl.getAttribute('src') : (catalogMatch ? catalogMatch.image : 'images/coffee1.jpg');

      const quickBtn = document.createElement('button');
      quickBtn.type = 'button';
      quickBtn.className = 'quick-add-btn';
      quickBtn.textContent = '+ Quick Add';
      quickBtn.onclick = (e) => {
        e.preventDefault();
        Cart.add({
          id: catalogMatch ? catalogMatch.id : name.toLowerCase().replace(/[^a-z0-9]/g, '-'),
          name: name,
          price: price,
          category: catalogMatch ? catalogMatch.category : 'food',
          image: image
        }, 1);
      };

      const wrapper = document.createElement('div');
      wrapper.className = 'menu-item-actions';
      viewBtn.parentNode.insertBefore(wrapper, viewBtn);
      wrapper.appendChild(viewBtn);
      wrapper.appendChild(quickBtn);
    });
  }
};

// Member Pass Page
const MemberPage = {
  activeCountdownInterval: null,
  currentMember: null,

  async init() {
    const sess = Auth.getSession();
    if (!sess) {
      window.location.replace('login.html?redirect=member.html');
      return;
    }

    showConfigBanner();

    const loadingEl = document.getElementById('customer-loading-state');
    const passBox = document.getElementById('customer-pass-box');

    if (!configured) {
      if (loadingEl) {
        loadingEl.textContent = 'Configure Firebase in js/firebase-config.js to load your live Cloud Firestore member pass.';
      }
      if (passBox) passBox.style.display = 'none';
      return;
    }

    await this.loadAndRender();
  },

  async loadAndRender() {
    const loadingEl = document.getElementById('customer-loading-state');
    const passBox = document.getElementById('customer-pass-box');

    try {
      const member = await Auth.refreshActiveSession();
      if (!member) {
        window.location.replace('login.html?redirect=member.html');
        return;
      }
      this.currentMember = member;

      const [vouchers, txns] = await Promise.all([
        Loyalty.getVouchersForMember(member.id),
        Loyalty.getTransactions(member.id)
      ]);

      if (loadingEl) loadingEl.style.display = 'none';
      if (passBox) passBox.style.display = 'block';

      this.renderMemberCard(member);
      this.renderVouchers(member, vouchers);
      this.renderLedger(txns);
    } catch (err) {
      if (loadingEl) {
        loadingEl.style.color = '#b91c1c';
        loadingEl.textContent = `Unable to load Cloud Firestore data: ${err.message}`;
      }
    }
  },

  logout() {
    Auth.logout('login.html');
  },

  renderMemberCard(member) {
    document.getElementById('display-user-name').textContent = member.name.toUpperCase();
    document.getElementById('card-name').textContent = member.name.toUpperCase();
    document.getElementById('card-phone').textContent = member.phone;
    document.getElementById('card-points').textContent = (member.pointsBalance || 0).toLocaleString();

    const bdayBanner = document.getElementById('card-birthday-banner');
    if (bdayBanner) {
      bdayBanner.style.display = isBirthdayMonth(member.dob) ? 'flex' : 'none';
    }

    const pts = member.pointsBalance || 0;
    const pct = Math.min(100, Math.round((pts / 1000) * 100));
    document.getElementById('card-progress-bar').style.width = pct + '%';
    document.getElementById('card-progress-percent').textContent = pct + '%';
    document.getElementById('card-progress-text').textContent = pts >= 1000
      ? '1,000 PTS Reached — Eligible for Free Drink'
      : `${(1000 - pts).toLocaleString()} PTS until next Free Drink`;

    const daysLeft = getDaysRemaining(member.expiresAt);
    const status = member.status;
    const badgeEl = document.getElementById('card-expiry-badge');
    const badgeText = document.getElementById('card-expiry-text');
    const lockNotice = document.getElementById('card-lock-notice');

    badgeEl.className = 'expiry-badge';
    if (status === 'ACTIVE') {
      badgeEl.classList.add('badge-active');
      badgeText.textContent = `ACTIVE · ${daysLeft} DAYS LEFT`;
      if (lockNotice) lockNotice.style.display = 'none';
    } else if (status === 'EXPIRING_SOON') {
      badgeEl.classList.add('badge-expiring');
      badgeText.textContent = `EXPIRING SOON · ${daysLeft} DAYS LEFT`;
      if (lockNotice) {
        lockNotice.style.display = 'block';
        lockNotice.className = 'lifecycle-notice notice-amber';
        lockNotice.textContent = `⚠ Membership expires in ${daysLeft} days. Renew at counter to keep your ${pts.toLocaleString()} PTS active.`;
      }
    } else if (status === 'FROZEN_GRACE') {
      badgeEl.classList.add('badge-frozen');
      const graceDay = Math.min(7, Math.max(1, Math.abs(daysLeft)));
      badgeText.textContent = `FROZEN GRACE · DAY ${graceDay}/7`;
      if (lockNotice) {
        lockNotice.style.display = 'block';
        lockNotice.className = 'lifecycle-notice notice-red';
        lockNotice.textContent = `🔒 7-Day Frozen Grace Period (Day ${graceDay} of 7). Your ${pts.toLocaleString()} PTS are preserved, but redemptions & transfers are disabled until counter renewal.`;
      }
    } else {
      badgeEl.classList.add('badge-expired');
      badgeText.textContent = `EXPIRED · POINTS RESET`;
      if (lockNotice) {
        lockNotice.style.display = 'block';
        lockNotice.className = 'lifecycle-notice notice-red';
        lockNotice.textContent = `✕ Membership expired past Day 188. Points were reset to 0. Ask the bartender to renew (+180 days) to reactivate.`;
      }
    }

    const isLocked = status === 'FROZEN_GRACE' || status === 'EXPIRED_RESET';
    const redeemBtn = document.getElementById('btn-redeem-free-drink');
    const transferBtn = document.getElementById('btn-open-transfer');
    if (redeemBtn) redeemBtn.disabled = isLocked || pts < 1000;
    if (transferBtn) transferBtn.disabled = isLocked || pts < 100;
  },

  async redeemDrinkVoucher() {
    if (!this.currentMember) return;
    const btn = document.getElementById('btn-redeem-free-drink');
    await withButtonLoading(btn, 'CONVERTING...', async () => {
      try {
        await Loyalty.redeemVoucher(this.currentMember.id);
        Toast.show('✓ Converted 1,000 PTS into a Free Drink Voucher!');
        await this.loadAndRender();
      } catch (err) {
        alert(err.message);
      }
    });
  },

  renderVouchers(member, vouchers) {
    const container = document.getElementById('vouchers-list-container');
    const countBadge = document.getElementById('wallet-count-badge');
    const isLocked = member.status === 'FROZEN_GRACE' || member.status === 'EXPIRED_RESET';

    const availableCount = vouchers.filter(v => v.status === 'STORED' || v.status === 'ACTIVE_TICKET').length;
    if (countBadge) countBadge.textContent = `(${availableCount} Available)`;

    if (vouchers.length === 0) {
      container.innerHTML = `
        <div style="border: 1px dashed #000; padding: 22px; text-align: center; color: #666; font-size: 0.78rem;">
          No vouchers in wallet. Reach 1,000 PTS to convert into a Free Handcrafted Drink voucher.
        </div>
      `;
      return;
    }

    container.innerHTML = vouchers.map(v => {
      const expDate = new Date(v.expiresAt).toLocaleDateString();
      let actionHtml = '';
      if (v.status === 'STORED') {
        actionHtml = `<button type="button" class="voucher-btn" ${isLocked ? 'disabled' : ''} onclick="BNB.MemberPage.startTicketCountdown('${v.id}', this)">Use Now at Counter</button>`;
      } else if (v.status === 'ACTIVE_TICKET') {
        actionHtml = `<button type="button" class="voucher-btn" style="background: #1b5e20; border-color: #1b5e20;" onclick="BNB.MemberPage.showActiveTicket('${v.ticketCode}', '${v.ticketExpiresAt}')">Show Live Pass (${v.ticketCode})</button>`;
      } else if (v.status === 'REDEEMED') {
        const viaOrder = v.redeemedOrderId ? `Order #${v.redeemedOrderId}` : 'Counter';
        actionHtml = `<span style="font-size: 0.7rem; color: #1b5e20; font-weight: 900; text-transform: uppercase;">✓ Used (${escapeHtml(viaOrder)})</span>`;
      } else {
        actionHtml = `<span style="font-size: 0.7rem; color: #707070; font-weight: 700;">EXPIRED</span>`;
      }

      return `
        <div class="voucher-card">
          <div class="voucher-details">
            <h4>${escapeHtml(v.title)}</h4>
            <p>Valid until ${expDate} · Single-use at Counter or Online Checkout</p>
          </div>
          <div>${actionHtml}</div>
        </div>
      `;
    }).join('');
  },

  async startTicketCountdown(voucherId, btnEl = null) {
    if (!confirm('Activate 15-minute counter pass now? Only activate when ordering at the counter.')) return;
    await withButtonLoading(btnEl, 'ACTIVATING...', async () => {
      try {
        const voucher = await Loyalty.activateTicket(voucherId);
        this.showActiveTicket(voucher.ticketCode, voucher.ticketExpiresAt);
        await this.loadAndRender();
      } catch (err) {
        alert(err.message);
      }
    });
  },

  showActiveTicket(ticketCode, expiresAtIso) {
    document.getElementById('modal-ticket-code').textContent = ticketCode;
    document.getElementById('ticket-pass-modal').style.display = 'flex';

    if (this.activeCountdownInterval) clearInterval(this.activeCountdownInterval);

    const tick = () => {
      const ms = new Date(expiresAtIso).getTime() - Date.now();
      const clockEl = document.getElementById('modal-ticket-timer');
      if (ms <= 0) {
        if (clockEl) clockEl.textContent = '00:00 (EXPIRED)';
        clearInterval(this.activeCountdownInterval);
        this.loadAndRender();
        return;
      }
      const totalSec = Math.floor(ms / 1000);
      const m = Math.floor(totalSec / 60);
      const s = totalSec % 60;
      if (clockEl) clockEl.textContent = `${String(m).padStart(2, '0')}:${String(s).padStart(2, '0')}`;
    };

    tick();
    this.activeCountdownInterval = setInterval(tick, 1000);
  },

  closeTicketModal() {
    document.getElementById('ticket-pass-modal').style.display = 'none';
  },

  openTransferModal() {
    document.getElementById('transfer-recipient-phone').value = '';
    document.getElementById('transfer-recipient-name-preview').style.display = 'none';
    document.getElementById('transfer-points-amount').value = '';
    document.getElementById('transfer-sender-pin').value = '';
    document.getElementById('transfer-error-msg').style.display = 'none';
    document.getElementById('transfer-modal').style.display = 'flex';
  },

  closeTransferModal() {
    document.getElementById('transfer-modal').style.display = 'none';
  },

  async handleRecipientLookup() {
    if (!configured) return;
    const phone = document.getElementById('transfer-recipient-phone').value;
    const preview = document.getElementById('transfer-recipient-name-preview');
    const norm = normalizePhone(phone);

    if (norm.length < 9) {
      preview.style.display = 'none';
      return;
    }

    if (this.currentMember && norm === this.currentMember.id) {
      preview.textContent = '⚠ Cannot transfer to yourself';
      preview.style.color = '#9a3412';
      preview.style.display = 'block';
      return;
    }

    try {
      const recipient = await Loyalty.getMemberByPhone(norm);
      if (!recipient) {
        preview.textContent = '✕ Member not found';
        preview.style.color = '#b91c1c';
        preview.style.display = 'block';
      } else {
        preview.textContent = `✓ Recipient: ${recipient.name} (${recipient.status.replace('_', ' ')})`;
        preview.style.color = '#1b5e20';
        preview.style.display = 'block';
      }
    } catch (e) {
      preview.style.display = 'none';
    }
  },

  async handleTransferSubmit(e) {
    e.preventDefault();
    if (!this.currentMember) return;

    const form = e.target;
    const submitBtn = form.querySelector('input[type="submit"]');
    const phone = document.getElementById('transfer-recipient-phone').value;
    const pts = document.getElementById('transfer-points-amount').value;
    const pin = document.getElementById('transfer-sender-pin').value;
    const errEl = document.getElementById('transfer-error-msg');
    errEl.style.display = 'none';

    await withButtonLoading(submitBtn, 'TRANSFERRING...', async () => {
      try {
        const res = await Loyalty.transferPoints(this.currentMember.id, phone, pts, pin);
        this.closeTransferModal();
        Toast.show(`✓ Transferred ${res.points.toLocaleString()} PTS to ${res.recipient.name}`);
        await this.loadAndRender();
      } catch (err) {
        errEl.textContent = err.message;
        errEl.style.display = 'block';
      }
    });
  },

  renderLedger(txns) {
    const tbody = document.getElementById('customer-ledger-tbody');
    if (!tbody) return;

    if (!txns || txns.length === 0) {
      tbody.innerHTML = `<tr><td colspan="3" style="text-align: center; color: #707070;">No transactions yet.</td></tr>`;
      return;
    }

    tbody.innerHTML = txns.map(t => {
      const isPos = t.pointsDelta > 0;
      const isZero = t.pointsDelta === 0;
      const cls = isZero ? '' : (isPos ? 'delta-plus' : 'delta-minus');
      const txt = isZero ? '—' : (isPos ? `+${t.pointsDelta}` : `${t.pointsDelta}`);
      const dt = new Date(t.timestamp).toLocaleDateString();

      return `
        <tr>
          <td>${dt}</td>
          <td>${escapeHtml(t.reference)}</td>
          <td style="text-align: right;" class="${cls}">${txt}</td>
        </tr>
      `;
    }).join('');
  }
};

// Staff Accounts Engine
const StaffDB = {
  async authenticate(phone, pin) {
    const norm = normalizePhone(phone);
    const cleanPin = String(pin || '').trim();

    if (!norm || norm.length < 9) {
      return { success: false, error: 'Please enter a valid Malaysian phone number.' };
    }
    if (!/^\d{4}$/.test(cleanPin)) {
      return { success: false, error: 'PIN must be exactly 4 digits.' };
    }

    // Local Bootstrap Fallback
    if (!configured) {
      const match = DEFAULT_STAFF_ACCOUNTS.find(
        s => s.phoneNormalized === norm && s.active !== false && String(s.pin) === cleanPin
      );
      if (!match) {
        return { success: false, error: 'Invalid staff phone number or PIN.' };
      }
      return { success: true, staff: { ...match } };
    }

    const store = ensureDb();
    const snap = await getDocs(query(collection(store, 'staff'), where('phoneNormalized', '==', norm)));
    const docs = snap.docs.map(d => ({ id: d.id, outletId: OUTLET_ID, ...d.data() }));
    const activeDocs = docs.filter(s => s.active !== false);

    const lockedDoc = activeDocs.find(
      s => s.pinLockedUntil && Date.now() < new Date(s.pinLockedUntil).getTime()
    );
    if (lockedDoc) {
      const lockMs = new Date(lockedDoc.pinLockedUntil).getTime();
      const mins = Math.ceil((lockMs - Date.now()) / 60000);
      return { success: false, error: `Staff PIN locked due to 5 failed attempts. Try again in ${mins} min.` };
    }

    const matched = activeDocs.find(s => String(s.pin) === cleanPin);
    if (matched) {
      await Promise.all(
        activeDocs
          .filter(s => s.id === matched.id || (s.pinFailedAttempts || 0) > 0 || s.pinLockedUntil)
          .map(s =>
            updateDoc(doc(store, 'staff', s.id), {
              pinFailedAttempts: 0,
              pinLockedUntil: null,
              outletId: OUTLET_ID
            })
          )
      );
      return { success: true, staff: matched };
    }

    // Default Staff Bootstrap
    const def = DEFAULT_STAFF_ACCOUNTS.find(d => d.phoneNormalized === norm && d.pin === cleanPin);
    if (def && !docs.some(x => x.id === def.id)) {
      const bootstrapDoc = {
        ...def,
        pinFailedAttempts: 0,
        pinLockedUntil: null,
        createdAt: nowIso()
      };
      await setDoc(doc(store, 'staff', def.id), bootstrapDoc);
      return { success: true, staff: bootstrapDoc };
    }

    if (docs.length > 0 && activeDocs.length === 0) {
      return { success: false, error: 'This staff account has been deactivated.' };
    }

    if (activeDocs.length > 0) {
      const maxAttempts = Math.max(
        ...activeDocs.map(s =>
          s.pinLockedUntil && Date.now() >= new Date(s.pinLockedUntil).getTime()
            ? 0
            : (s.pinFailedAttempts || 0)
        )
      );
      const nextAttempts = maxAttempts + 1;
      if (nextAttempts >= 5) {
        const lockUntil = new Date(Date.now() + 15 * 60 * 1000).toISOString();
        await Promise.all(
          activeDocs.map(s =>
            updateDoc(doc(store, 'staff', s.id), {
              pinFailedAttempts: nextAttempts,
              pinLockedUntil: lockUntil
            })
          )
        );
        return { success: false, error: 'Incorrect PIN. 5 failed attempts reached — locked for 15 minutes.' };
      }
      await Promise.all(
        activeDocs.map(s =>
          updateDoc(doc(store, 'staff', s.id), {
            pinFailedAttempts: nextAttempts,
            pinLockedUntil: null
          })
        )
      );
      return { success: false, error: `Incorrect PIN. ${5 - nextAttempts} attempts remaining.` };
    }

    return { success: false, error: 'Invalid staff phone number or PIN.' };
  },

  async getAll() {
    if (!configured) {
      return DEFAULT_STAFF_ACCOUNTS.map(s => ({ ...s }));
    }
    const store = ensureDb();
    const snap = await getDocs(collection(store, 'staff'));
    const list = [];
    snap.forEach(d => {
      list.push({ id: d.id, outletId: OUTLET_ID, ...d.data() });
    });

    if (list.length === 0) {
      return DEFAULT_STAFF_ACCOUNTS.map(s => ({ ...s }));
    }

    list.sort((a, b) => {
      const aActive = a.active !== false ? 0 : 1;
      const bActive = b.active !== false ? 0 : 1;
      if (aActive !== bActive) return aActive - bActive;
      const roleCmp = (a.role || '').localeCompare(b.role || '');
      if (roleCmp !== 0) return roleCmp;
      return (a.name || '').localeCompare(b.name || '');
    });
    return list;
  },

  async createStaff({ name, phone, role, pin }) {
    const store = ensureDb();
    const cleanDisplay = String(phone || '').trim();
    const norm = normalizePhone(cleanDisplay);
    const cleanPin = String(pin || '').trim();
    const cleanRole = role === 'OWNER' ? 'OWNER' : 'BARTENDER';

    if (!String(name || '').trim()) {
      throw new Error('Staff name is required.');
    }
    if (!MY_MOBILE_REGEX.test(norm)) {
      throw new Error(MY_MOBILE_ERROR);
    }
    if (!/^\d{4}$/.test(cleanPin)) {
      throw new Error('PIN must be exactly 4 digits.');
    }

    const staffId = `${norm}_${cleanRole}`;
    const phoneSnap = await getDocs(query(collection(store, 'staff'), where('phoneNormalized', '==', norm)));
    const pinConflict = phoneSnap.docs.find(d => {
      const data = d.data();
      return data.active !== false && String(data.pin) === cleanPin && d.id !== staffId;
    });
    if (pinConflict) {
      throw new Error('This phone number already has an active role using that PIN. Choose a different 4-digit PIN.');
    }

    const staffRef = doc(store, 'staff', staffId);
    const staffDoc = {
      id: staffId,
      outletId: OUTLET_ID,
      name: String(name).trim(),
      phone: cleanDisplay,
      phoneNormalized: norm,
      role: cleanRole,
      pin: cleanPin,
      active: true,
      pinFailedAttempts: 0,
      pinLockedUntil: null,
      createdAt: nowIso()
    };

    await runTransaction(store, async (tx) => {
      const existing = await tx.get(staffRef);
      if (existing.exists() && existing.data().active !== false) {
        throw new Error(`An active ${cleanRole} account already exists for this phone number.`);
      }
      tx.set(staffRef, staffDoc);
    });

    return staffDoc;
  },

  async updateStaff(oldStaffId, { name, phone, role, pin }, currentStaffId) {
    const store = ensureDb();
    const cleanOldId = String(oldStaffId || '').trim();
    const cleanName = String(name || '').trim();
    const cleanDisplay = String(phone || '').trim();
    const newNorm = normalizePhone(cleanDisplay);
    const newRole = role === 'OWNER' ? 'OWNER' : 'BARTENDER';
    const cleanPin = String(pin || '').trim();

    if (!cleanOldId) throw new Error('Invalid staff account identifier.');
    if (!cleanName) throw new Error('Staff name is required.');
    if (!MY_MOBILE_REGEX.test(newNorm)) {
      throw new Error(MY_MOBILE_ERROR);
    }
    if (cleanPin && !/^\d{4}$/.test(cleanPin)) {
      throw new Error('PIN must be exactly 4 digits.');
    }
    if (cleanOldId === String(currentStaffId || '').trim() && newRole !== 'OWNER') {
      throw new Error('You cannot change the role of the Owner account you are currently signed in with.');
    }

    const newId = `${newNorm}_${newRole}`;
    const oldRef = doc(store, 'staff', cleanOldId);
    const newRef = doc(store, 'staff', newId);

    const existingOldSnap = await getDoc(oldRef);
    const defaultMatch = DEFAULT_STAFF_ACCOUNTS.find(d => d.id === cleanOldId) || null;
    const preBase = existingOldSnap.exists() ? existingOldSnap.data() : defaultMatch;
    if (!preBase) throw new Error('Staff account not found.');

    const effectivePin = cleanPin || String(preBase.pin || '');
    if (!/^\d{4}$/.test(effectivePin)) {
      throw new Error('Please enter a valid 4-digit PIN.');
    }

    const phoneSnap = await getDocs(query(collection(store, 'staff'), where('phoneNormalized', '==', newNorm)));
    const pinConflict = phoneSnap.docs.find(d => {
      const data = d.data();
      return data.active !== false && String(data.pin) === effectivePin && d.id !== cleanOldId && d.id !== newId;
    });
    if (pinConflict) {
      throw new Error('This phone number already has an active role using that PIN. Choose a different 4-digit PIN.');
    }

    const updatedDoc = await runTransaction(store, async (tx) => {
      if (newId === cleanOldId) {
        const oldSnap = await tx.get(oldRef);
        const base = oldSnap.exists() ? oldSnap.data() : defaultMatch;
        if (!base) throw new Error('Staff account not found.');

        const nextDoc = {
          ...base,
          id: cleanOldId,
          outletId: OUTLET_ID,
          name: cleanName,
          phone: cleanDisplay,
          phoneNormalized: newNorm,
          role: newRole,
          active: base.active !== false,
          pin: cleanPin || String(base.pin || effectivePin),
          pinFailedAttempts: cleanPin ? 0 : (base.pinFailedAttempts || 0),
          pinLockedUntil: cleanPin ? null : (base.pinLockedUntil || null),
          createdAt: base.createdAt || nowIso(),
          updatedAt: nowIso()
        };
        tx.set(oldRef, nextDoc);
        return nextDoc;
      }

      const oldSnap = await tx.get(oldRef);
      const newSnap = await tx.get(newRef);
      const base = oldSnap.exists() ? oldSnap.data() : defaultMatch;
      if (!base) throw new Error('Staff account not found.');
      if (newSnap.exists() && newSnap.data().active !== false) {
        throw new Error(`An active ${newRole} account already exists for this phone number.`);
      }

      const nextDoc = {
        ...base,
        id: newId,
        outletId: OUTLET_ID,
        name: cleanName,
        phone: cleanDisplay,
        phoneNormalized: newNorm,
        role: newRole,
        active: base.active !== false,
        pin: cleanPin || String(base.pin || effectivePin),
        pinFailedAttempts: cleanPin ? 0 : (base.pinFailedAttempts || 0),
        pinLockedUntil: cleanPin ? null : (base.pinLockedUntil || null),
        createdAt: base.createdAt || nowIso(),
        updatedAt: nowIso()
      };
      tx.set(newRef, nextDoc);
      if (oldSnap.exists()) {
        tx.update(oldRef, {
          active: false,
          outletId: OUTLET_ID,
          migratedTo: newId,
          updatedAt: nowIso()
        });
      }
      return nextDoc;
    });

    if (newId !== cleanOldId) {
      try {
        await deleteDoc(oldRef);
      } catch (_) {}
    }

    return updatedDoc;
  },

  async deactivateStaff(staffId, currentStaffId) {
    const store = ensureDb();
    const cleanTargetId = String(staffId || '').trim();
    const cleanCurrentId = String(currentStaffId || '').trim();

    if (!cleanTargetId) {
      throw new Error('Invalid staff account identifier.');
    }
    if (cleanTargetId === cleanCurrentId) {
      throw new Error('You cannot deactivate the account you are currently signed in with.');
    }

    await updateDoc(doc(store, 'staff', cleanTargetId), {
      active: false,
      outletId: OUTLET_ID
    });
  }
};

// Staff Portal Controller
const StaffPortal = {
  staffSession: null,
  activeView: 'bartender',
  membersCache: [],
  transactionsCache: [],
  staffCache: [],
  reservationsCache: [],
  reservationFilter: 'upcoming',
  reservationsLoadError: null,
  reservationUnsub: null,
  soundEnabled: true,
  alertAudio: new Audio('notification.mp3'),
  selectedMemberId: null,

  getSession() {
    try {
      const raw = sessionStorage.getItem(KEYS.STAFF_SESSION);
      return raw ? JSON.parse(raw) : null;
    } catch (e) {
      return null;
    }
  },

  saveSession(sessionObj) {
    sessionStorage.setItem(KEYS.STAFF_SESSION, JSON.stringify(sessionObj));
    this.staffSession = sessionObj;
  },

  clearSession() {
    sessionStorage.removeItem(KEYS.STAFF_SESSION);
    this.staffSession = null;
  },

  async init() {
    if (!document.getElementById('staff-auth-gate')) return;
    const unlockOnce = () => {
      this.unlockAlertAudio();
      window.removeEventListener('pointerdown', unlockOnce);
      window.removeEventListener('keydown', unlockOnce);
    };
    window.addEventListener('pointerdown', unlockOnce, { once: true });
    window.addEventListener('keydown', unlockOnce, { once: true });

    this.staffSession = this.getSession();

    if (this.staffSession) {
      this.activeView = this.staffSession.role === 'OWNER' ? 'owner' : 'bartender';
      await this.renderUnlockedPortal();
    } else {
      this.renderAuthGate();
    }
  },

  renderAuthGate() {
    const gate = document.getElementById('staff-auth-gate');
    const shell = document.getElementById('staff-portal-shell');
    if (gate) gate.style.display = 'flex';
    if (shell) shell.style.display = 'none';

    const phoneInput = document.getElementById('staff-phone-input');
    const pinInput = document.getElementById('staff-pin-input');
    if (phoneInput) phoneInput.value = '';
    if (pinInput) pinInput.value = '';
    if (phoneInput) phoneInput.focus();
  },

  async handleStaffLogin(e) {
    e.preventDefault();
    this.unlockAlertAudio();
    const form = e.target;
    const submitBtn = form.querySelector('input[type="submit"]');
    const phoneInput = document.getElementById('staff-phone-input');
    const pinInput = document.getElementById('staff-pin-input');
    const errEl = document.getElementById('staff-pin-error');

    const phone = String(phoneInput ? phoneInput.value : '').trim();
    const pin = String(pinInput ? pinInput.value : '').trim();

    if (errEl) errEl.style.display = 'none';

    await withButtonLoading(submitBtn, 'VERIFYING...', async () => {
      try {
        const res = await StaffDB.authenticate(phone, pin);
        if (!res.success) {
          if (errEl) {
            errEl.textContent = res.error;
            errEl.style.display = 'block';
          }
          if (pinInput) pinInput.value = '';
          return;
        }

        const staff = res.staff;
        const sessionObj = {
          id: staff.id,
          role: staff.role,
          staffName: staff.name,
          phone: staff.phone,
          outletId: OUTLET_ID,
          loggedInAt: nowIso()
        };
        this.saveSession(sessionObj);
        this.activeView = staff.role === 'OWNER' ? 'owner' : 'bartender';
        Toast.show(`✓ Unlocked as ${staff.name} (${staff.role})`);
        await this.renderUnlockedPortal();
      } catch (err) {
        if (errEl) {
          errEl.textContent = err.message || 'Unable to authenticate staff.';
          errEl.style.display = 'block';
        }
      }
    });
  },

  logout() {
    this.stopReservationListener();
    this.clearSession();
    this.membersCache = [];
    this.transactionsCache = [];
    this.staffCache = [];
    this.reservationsCache = [];
    this.reservationsLoadError = null;
    this.selectedMemberId = null;
    this.updatePendingReservationsBadge();
    this.renderAuthGate();
  },

  async renderUnlockedPortal() {
    const gate = document.getElementById('staff-auth-gate');
    const shell = document.getElementById('staff-portal-shell');
    if (gate) gate.style.display = 'none';
    if (shell) shell.style.display = 'block';

    showConfigBanner('staff-portal-wrapper');

    const isOwner = this.staffSession && this.staffSession.role === 'OWNER';
    const roleBadge = document.getElementById('staff-role-badge');
    const ownerTabBtn = document.getElementById('btn-staff-owner');
    const ownerViewEl = document.getElementById('owner-view');

    if (roleBadge && this.staffSession) {
      const phoneLabel = this.staffSession.phone ? ` · ${this.staffSession.phone}` : '';
      roleBadge.textContent = `${this.staffSession.role}${phoneLabel}`;
    }
    if (ownerTabBtn) {
      ownerTabBtn.style.display = isOwner ? 'inline-flex' : 'none';
    }
    if (!isOwner && ownerViewEl) {
      ownerViewEl.style.display = 'none';
      this.activeView = 'bartender';
    }

    this.switchTab(this.activeView);
    if (configured) {
      this.startReservationListener();
    }
    await this.refreshData();
  },

  // Live Reservation Alerts
  unlockAlertAudio() {
    if (!this.alertAudio) return;
    try {
      this.alertAudio.muted = true;
      const playPromise = this.alertAudio.play();
      if (playPromise && typeof playPromise.then === 'function') {
        playPromise.then(() => {
          this.alertAudio.pause();
          this.alertAudio.currentTime = 0;
          this.alertAudio.muted = false;
        }).catch(() => {
          this.alertAudio.muted = false;
        });
      } else {
        this.alertAudio.pause();
        this.alertAudio.currentTime = 0;
        this.alertAudio.muted = false;
      }
    } catch (_) {
      this.alertAudio.muted = false;
    }
  },

  playReservationAlert() {
    if (!this.soundEnabled || !this.alertAudio) return;
    try {
      this.alertAudio.muted = false;
      this.alertAudio.currentTime = 0;
      const playPromise = this.alertAudio.play();
      if (playPromise && typeof playPromise.catch === 'function') {
        playPromise.catch(() => {});
      }
    } catch (_) {}
  },

  updatePendingReservationsBadge() {
    const badge = document.getElementById('nav-res-pending-badge');
    if (!badge) return;
    const todayStr = getLocalTodayDateStr();
    const pendingCount = this.reservationsCache.filter(r =>
      String(r.date || '') >= todayStr &&
      String(r.status || 'PENDING').toUpperCase() === 'PENDING'
    ).length;

    badge.textContent = String(pendingCount);
    badge.style.display = pendingCount > 0 ? 'inline-block' : 'none';
  },

  stopReservationListener() {
    if (typeof this.reservationUnsub === 'function') {
      this.reservationUnsub();
    }
    this.reservationUnsub = null;
  },

  startReservationListener() {
    this.stopReservationListener();
    if (!configured) return;

    let isInitialSnapshot = true;
    this.reservationUnsub = onSnapshot(
      collection(ensureDb(), 'reservations'),
      (snapshot) => {
        const list = [];
        snapshot.forEach(d => {
          list.push({ id: d.id, outletId: OUTLET_ID, ...d.data() });
        });
        list.sort((a, b) => {
          const dateCmp = String(a.date || '').localeCompare(String(b.date || ''));
          if (dateCmp !== 0) return dateCmp;
          const timeCmp = String(a.timeSlot || '').localeCompare(String(b.timeSlot || ''));
          if (timeCmp !== 0) return timeCmp;
          return String(a.createdAt || '').localeCompare(String(b.createdAt || ''));
        });

        this.reservationsCache = list;
        this.reservationsLoadError = null;
        this.renderReservationsTable();
        this.updatePendingReservationsBadge();

        if (!isInitialSnapshot) {
          const addedPending = snapshot.docChanges()
            .filter(change => change.type === 'added')
            .map(change => ({ id: change.doc.id, ...change.doc.data() }))
            .filter(docData => String(docData.status || 'PENDING').toUpperCase() === 'PENDING');

          if (addedPending.length > 0) {
            this.playReservationAlert();
            addedPending.forEach(docData => {
              const timeText = docData.timeLabel || docData.timeSlot || '';
              Toast.show(`New reservation: ${docData.name} (${docData.pax} Pax · ${timeText})`);
            });
          }
        }
        isInitialSnapshot = false;
      },
      (err) => {
        this.reservationsLoadError = err && (err.code === 'permission-denied' || /permission/i.test(err.message || ''))
          ? 'Publish the "reservations" rules from README.md in Firebase Console to load table reservations.'
          : (err?.message || 'Unable to load table reservations.');
        this.renderReservationsTable();
        this.updatePendingReservationsBadge();
      }
    );
  },

  switchTab(view) {
    const isOwner = this.staffSession && this.staffSession.role === 'OWNER';
    if (view === 'owner' && !isOwner) {
      view = 'bartender';
    }
    this.activeView = view;

    const bBtn = document.getElementById('btn-staff-bartender');
    const rBtn = document.getElementById('btn-staff-reservations');
    const oBtn = document.getElementById('btn-staff-owner');
    const bView = document.getElementById('bartender-view');
    const rView = document.getElementById('reservations-view');
    const oView = document.getElementById('owner-view');

    if (bBtn) bBtn.classList.toggle('active', view === 'bartender');
    if (rBtn) rBtn.classList.toggle('active', view === 'reservations');
    if (oBtn) oBtn.classList.toggle('active', view === 'owner');
    if (bView) bView.style.display = view === 'bartender' ? 'block' : 'none';
    if (rView) rView.style.display = view === 'reservations' ? 'block' : 'none';
    if (oView) oView.style.display = view === 'owner' && isOwner ? 'block' : 'none';
  },

  async refreshData() {
    const resultsEl = document.getElementById('counter-search-results');
    const detailsEl = document.getElementById('counter-member-details-box');
    const refreshBtn = document.getElementById('btn-staff-refresh');
    const isOwner = this.staffSession && this.staffSession.role === 'OWNER';

    if (!configured) {
      if (resultsEl) {
        resultsEl.innerHTML = `<div style="padding: 24px; text-align: center; color: #595959; font-size: 0.85rem;">Configure Firebase in <code>js/firebase-config.js</code> to load live members.</div>`;
      }
      if (detailsEl) {
        detailsEl.innerHTML = `<div style="text-align: center; padding: 40px 20px; color: #595959;">Waiting for Firebase configuration.</div>`;
      }
      this.reservationsCache = [];
      this.reservationsLoadError = 'Configure Firebase in js/firebase-config.js to load live reservations.';
      this.renderReservationsTable();
      if (isOwner) {
        this.staffCache = await StaffDB.getAll();
        this.renderOwnerDashboard();
      }
      return;
    }

    await withButtonLoading(refreshBtn, 'SYNCING...', async () => {
      try {
        this.reservationsLoadError = null;
        const [members, reservations] = await Promise.all([
          Loyalty.getMembers(),
          Reservations.getAll().catch(err => {
            this.reservationsLoadError = err && (err.code === 'permission-denied' || /permission/i.test(err.message || ''))
              ? 'Publish the "reservations" rules from README.md in Firebase Console to load table reservations.'
              : (err?.message || 'Unable to load table reservations.');
            return [];
          })
        ]);
        this.membersCache = members;
        this.reservationsCache = reservations;

        if (!this.selectedMemberId || !members.some(m => m.id === this.selectedMemberId)) {
          this.selectedMemberId = members.length > 0 ? members[0].id : null;
        }

        if (isOwner) {
          const [txns, staffList] = await Promise.all([
            Loyalty.getTransactions(),
            StaffDB.getAll()
          ]);
          this.transactionsCache = txns;
          this.staffCache = staffList;
          this.renderOwnerDashboard();
        }

        this.renderReservationsTable();
        this.renderCounterDirectory();
        await this.renderSelectedCounterMember();
      } catch (err) {
        if (resultsEl) {
          resultsEl.innerHTML = `<div style="padding: 24px; text-align: center; color: #b91c1c; font-size: 0.82rem;">Error loading Firestore data: ${escapeHtml(err.message)}</div>`;
        }
      }
    });
  },

  // Counter Directory
  renderCounterDirectory() {
    const input = document.getElementById('counter-search-input');
    const queryStr = (input ? input.value : '').trim().toLowerCase();
    const resultsEl = document.getElementById('counter-search-results');
    const countEl = document.getElementById('counter-results-count');
    if (!resultsEl) return;

    const normQuery = normalizePhone(queryStr);
    const filtered = this.membersCache.filter(m => {
      if (!queryStr) return true;
      return (
        (m.name || '').toLowerCase().includes(queryStr) ||
        (m.phone || '').toLowerCase().includes(queryStr) ||
        (normQuery && normalizePhone(m.phone).includes(normQuery)) ||
        (m.dob && m.dob.includes(queryStr))
      );
    });

    if (countEl) countEl.textContent = filtered.length;

    if (filtered.length === 0) {
      resultsEl.innerHTML = `<div style="padding: 24px; text-align: center; color: #707070; font-size: 0.85rem;">No members match "${escapeHtml(queryStr)}".</div>`;
      return;
    }

    resultsEl.innerHTML = filtered.map(m => {
      const isSel = m.id === this.selectedMemberId;
      const bday = isBirthdayMonth(m.dob) ? `<span class="birthday-tag">Birthday Month</span>` : '';
      const daysLeft = getDaysRemaining(m.expiresAt);
      const badgeClass = m.status === 'ACTIVE' ? 'badge-active'
        : m.status === 'EXPIRING_SOON' ? 'badge-expiring'
        : m.status === 'FROZEN_GRACE' ? 'badge-frozen' : 'badge-expired';

      return `
        <div class="search-item ${isSel ? 'selected' : ''}" onclick="BNB.StaffPortal.selectCounterMember('${m.id}')">
          <div class="search-item-top">
            <span class="search-item-name">${escapeHtml(m.name)}</span>
            ${bday}
          </div>
          <div style="display: flex; justify-content: space-between; align-items: baseline; margin-top: 4px;">
            <span class="search-item-phone">${escapeHtml(m.phone)} · DOB: ${escapeHtml(m.dob || 'N/A')}</span>
            <span style="font-weight: 900; font-size: 0.85rem;">${(m.pointsBalance || 0).toLocaleString()} PTS</span>
          </div>
          <div style="margin-top: 6px;">
            <span class="expiry-badge ${badgeClass}" style="font-size: 0.6rem;">${m.status.replace('_', ' ')} (${daysLeft}d)</span>
          </div>
        </div>
      `;
    }).join('');
  },

  async selectCounterMember(memberId) {
    this.selectedMemberId = memberId;
    this.renderCounterDirectory();
    await this.renderSelectedCounterMember();
  },

  async renderSelectedCounterMember() {
    const box = document.getElementById('counter-member-details-box');
    if (!box) return;

    const member = this.membersCache.find(m => m.id === this.selectedMemberId) || null;
    if (!member) {
      box.innerHTML = `<div style="text-align: center; padding: 40px 20px; color: #707070;">Select a member from the directory or quick-register a walk-in customer.</div>`;
      return;
    }

    let activeTickets = [];
    if (configured) {
      try {
        const vouchers = await Loyalty.getVouchersForMember(member.id);
        activeTickets = vouchers.filter(v => v.status === 'ACTIVE_TICKET');
      } catch (e) {}
    }

    const daysLeft = getDaysRemaining(member.expiresAt);
    const activeTicketHint = activeTickets.length > 0
      ? `<div style="background: #e8f5e9; border: 1px solid #2e7d32; color: #1b5e20; padding: 8px 12px; font-size: 0.75rem; font-weight: 700; margin-bottom: 10px;">Active 15-min pass detected for this member: ${activeTickets.map(t => escapeHtml(t.ticketCode)).join(', ')}</div>`
      : '';

    const bdayBanner = isBirthdayMonth(member.dob)
      ? `<div class="birthday-callout" style="margin-bottom: 18px; padding: 10px 14px;">
           <span style="font-size: 0.75rem; font-weight: 700; letter-spacing: 0.6px;">BIRTHDAY MEMBER — Eligible for 50% Birthday Cake perk!</span>
         </div>`
      : '';

    box.innerHTML = `
      ${bdayBanner}
      <div style="display: flex; justify-content: space-between; align-items: flex-start; border-bottom: 1px solid #000; padding-bottom: 15px; margin-bottom: 20px;">
        <div>
          <h3 style="letter-spacing: 2px; text-transform: uppercase;">${escapeHtml(member.name)}</h3>
          <p style="font-size: 0.8rem; color: #595959;">${escapeHtml(member.phone)} · DOB: ${escapeHtml(member.dob || 'N/A')}</p>
          <p style="font-size: 0.7rem; color: #707070; margin-top: 2px;">Member ID: ${escapeHtml(member.id)}</p>
        </div>
        <div style="text-align: right;">
          <div style="font-size: 1.8rem; font-weight: 900; font-variant-numeric: tabular-nums;">${(member.pointsBalance || 0).toLocaleString()} <span style="font-size: 0.8rem; color: #595959;">PTS</span></div>
          <div style="font-size: 0.7rem; font-weight: 700; color: #707070;">LIFETIME: ${(member.lifetimePoints || 0).toLocaleString()} PTS</div>
        </div>
      </div>

      <div style="margin-bottom: 24px;">
        <h4 style="font-size: 0.75rem; letter-spacing: 1.5px; text-transform: uppercase; margin-bottom: 8px;">1. + Add Points (RM 1 = 10 PTS)</h4>
        <div class="quick-points-grid">
          <button type="button" class="quick-pts-btn" onclick="BNB.StaffPortal.counterAddPoints(10, this)">+RM 10 (100 PTS)</button>
          <button type="button" class="quick-pts-btn" onclick="BNB.StaffPortal.counterAddPoints(15, this)">+RM 15 (150 PTS)</button>
          <button type="button" class="quick-pts-btn" onclick="BNB.StaffPortal.counterAddPoints(25, this)">+RM 25 (250 PTS)</button>
          <button type="button" class="quick-pts-btn" onclick="BNB.StaffPortal.counterAddPoints(50, this)">+RM 50 (500 PTS)</button>
        </div>
        <div style="display: flex; gap: 8px; margin-top: 8px;">
          <input type="number" id="custom-bill-amount" placeholder="Custom Bill (RM)" min="1" step="0.5" style="margin: 0; padding: 10px;">
          <button type="button" class="view-btn" style="margin: 0; white-space: nowrap;" onclick="BNB.StaffPortal.counterAddCustomPoints(this)">Award Points</button>
        </div>
      </div>

      <div style="margin-bottom: 24px; border-top: 1px solid #eee; padding-top: 18px;">
        <h4 style="font-size: 0.75rem; letter-spacing: 1.5px; text-transform: uppercase; margin-bottom: 8px;">2. Verify Active 15-Min Redemption Ticket</h4>
        ${activeTicketHint}
        <div style="display: flex; gap: 8px;">
          <input type="text" id="burn-ticket-code" placeholder="Enter #XXXX" style="margin: 0; padding: 10px; font-family: monospace; font-size: 1rem; font-weight: 900; letter-spacing: 2px;">
          <button type="button" class="view-btn" style="margin: 0; white-space: nowrap; background: #1b5e20; border-color: #1b5e20;" onclick="BNB.StaffPortal.counterBurnTicket(this)">Verify &amp; Burn</button>
        </div>
      </div>

      <div style="border-top: 1px solid #eee; padding-top: 18px;">
        <h4 style="font-size: 0.75rem; letter-spacing: 1.5px; text-transform: uppercase; margin-bottom: 8px;">3. Membership Validity &amp; Renewal</h4>
        <p style="font-size: 0.75rem; color: #595959; margin-bottom: 12px;">
          Status: <b>${member.status.replace('_', ' ')}</b> (${daysLeft >= 0 ? daysLeft + ' days remaining' : Math.abs(daysLeft) + ' days overdue'}). Renewing extends validity by +180 days and unfreezes grace accounts.
        </p>
        <button type="button" class="view-btn" style="width: 100%; margin: 0;" onclick="BNB.StaffPortal.counterRenewMembership(this)">
          Renew Membership (+180 Days &amp; Unfreeze)
        </button>
      </div>
    `;
  },

  async counterAddPoints(rm, btnEl = null) {
    if (!this.selectedMemberId) return;
    await withButtonLoading(btnEl, 'ADDING...', async () => {
      try {
        const res = await Loyalty.addPoints(this.selectedMemberId, rm, 'Counter Bill', 'BARTENDER');
        Toast.show(`✓ Added +${res.pointsEarned} PTS to ${res.member.name}`);
        await this.refreshData();
      } catch (err) {
        alert(err.message);
      }
    });
  },

  async counterAddCustomPoints(btnEl = null) {
    const val = parseFloat(document.getElementById('custom-bill-amount')?.value);
    if (isNaN(val) || val <= 0) {
      alert('Enter a valid bill amount in RM.');
      return;
    }
    await this.counterAddPoints(val, btnEl);
  },

  async counterBurnTicket(btnEl = null) {
    const input = document.getElementById('burn-ticket-code');
    const code = input ? input.value.trim() : '';
    if (!code) {
      alert('Enter the 4-digit ticket code shown on the customer pass.');
      return;
    }
    await withButtonLoading(btnEl, 'VERIFYING...', async () => {
      try {
        const res = await Loyalty.burnTicket(code, 'BARTENDER');
        if (!res.success) {
          alert(`Verification Failed: ${res.error}`);
          return;
        }
        Toast.show(`✓ Burned Ticket ${res.voucher.ticketCode} for ${res.member?.name || 'Customer'}`);
        if (input) input.value = '';
        await this.refreshData();
      } catch (err) {
        alert(err.message);
      }
    });
  },

  async counterRenewMembership(btnEl = null) {
    if (!this.selectedMemberId) return;
    await withButtonLoading(btnEl, 'RENEWING...', async () => {
      try {
        const member = await Loyalty.renewMembership(this.selectedMemberId, 'BARTENDER');
        Toast.show(`✓ Renewed ${member.name} for +180 Days (ACTIVE)`);
        await this.refreshData();
      } catch (err) {
        alert(err.message);
      }
    });
  },

  openCounterRegisterModal() {
    document.getElementById('counter-reg-name').value = '';
    document.getElementById('counter-reg-phone').value = '';
    document.getElementById('counter-reg-dob').value = '';
    document.getElementById('counter-reg-error-msg').style.display = 'none';
    document.getElementById('counter-register-modal').style.display = 'flex';
  },

  closeCounterRegisterModal() {
    document.getElementById('counter-register-modal').style.display = 'none';
  },

  async handleCounterRegister(e) {
    e.preventDefault();
    const form = e.target;
    const submitBtn = form.querySelector('input[type="submit"]');
    const name = document.getElementById('counter-reg-name').value;
    const phone = document.getElementById('counter-reg-phone').value;
    const dob = document.getElementById('counter-reg-dob').value;
    const errEl = document.getElementById('counter-reg-error-msg');
    errEl.style.display = 'none';

    await withButtonLoading(submitBtn, 'ENROLLING...', async () => {
      try {
        const autoPin = normalizePhone(phone).slice(-4);
        const member = await Loyalty.createMember({ name, phone, dob, pin: autoPin, performedBy: 'BARTENDER' });
        this.closeCounterRegisterModal();
        this.selectedMemberId = member.id;
        Toast.show(`✓ Enrolled ${member.name} (Default PIN: ${autoPin})`);
        await this.refreshData();
      } catch (err) {
        errEl.textContent = err.message;
        errEl.style.display = 'block';
      }
    });
  },

  // Owner Dashboard
  renderOwnerDashboard() {
    const kpis = Loyalty.computeKpis(this.membersCache);
    const setEl = (id, val) => { const el = document.getElementById(id); if (el) el.textContent = val; };

    setEl('kpi-total-members', kpis.totalMembers);
    setEl('kpi-points-liability', kpis.totalPointsLiability.toLocaleString());
    setEl('kpi-expiring-soon', kpis.expiringSoonCount);
    setEl('kpi-frozen-grace', kpis.frozenGraceCount);

    this.renderStaffTable();
    this.renderOwnerMembersTable();
    this.renderAuditLedger();
  },

  renderStaffTable() {
    const tbody = document.getElementById('owner-staff-tbody');
    if (!tbody) return;

    const list = this.staffCache.length > 0 ? this.staffCache : DEFAULT_STAFF_ACCOUNTS;
    const currentId = this.staffSession ? String(this.staffSession.id) : '';

    tbody.innerHTML = list.map(s => {
      const isActive = s.active !== false;
      const isSelf = String(s.id) === currentId;
      const statusHtml = isActive
        ? `<span class="expiry-badge badge-active" style="font-size: 0.6rem;">ACTIVE</span>`
        : `<span class="expiry-badge badge-expired" style="font-size: 0.6rem;">INACTIVE</span>`;

      const editBtn = configured
        ? `<button type="button" class="quick-add-btn" style="padding: 6px 10px; min-height: 34px; font-size: 0.66rem;" onclick="BNB.StaffPortal.openEditStaffModal('${escapeHtml(s.id)}')">Edit</button>`
        : '';

      let actionHtml = `<span style="font-size: 0.68rem; color: #707070;">—</span>`;
      if (isSelf) {
        actionHtml = `<div style="display: inline-flex; align-items: center; gap: 8px; justify-content: flex-end; flex-wrap: wrap;"><span style="font-size: 0.68rem; font-weight: 700; color: #595959;">CURRENT SESSION</span>${editBtn}</div>`;
      } else if (configured) {
        const deactBtn = isActive
          ? `<button type="button" class="quick-add-btn" style="padding: 6px 10px; min-height: 34px; font-size: 0.66rem;" onclick="BNB.StaffPortal.deactivateStaff('${escapeHtml(s.id)}', this)">Deactivate</button>`
          : '';
        actionHtml = `<div style="display: inline-flex; align-items: center; gap: 6px; justify-content: flex-end; flex-wrap: wrap;">${editBtn}${deactBtn}</div>`;
      }

      return `
        <tr>
          <td><b>${escapeHtml(s.name)}</b></td>
          <td style="font-variant-numeric: tabular-nums;">${escapeHtml(s.phone)}</td>
          <td><span style="font-size: 0.65rem; border: 1px solid #000; padding: 2px 6px; font-weight: 900;">${escapeHtml(s.role)}</span></td>
          <td>${statusHtml}</td>
          <td style="text-align: right;">${actionHtml}</td>
        </tr>
      `;
    }).join('');
  },

  openAddStaffModal() {
    if (!this.staffSession || this.staffSession.role !== 'OWNER') return;
    document.getElementById('new-staff-name').value = '';
    document.getElementById('new-staff-phone').value = '';
    document.getElementById('new-staff-role').value = 'BARTENDER';
    document.getElementById('new-staff-pin').value = '';
    document.getElementById('new-staff-error').style.display = 'none';
    document.getElementById('add-staff-modal').style.display = 'flex';
  },

  closeAddStaffModal() {
    document.getElementById('add-staff-modal').style.display = 'none';
  },

  async handleAddStaff(e) {
    e.preventDefault();
    if (!this.staffSession || this.staffSession.role !== 'OWNER') return;

    const form = e.target;
    const submitBtn = form.querySelector('input[type="submit"]');
    const name = document.getElementById('new-staff-name').value;
    const phone = document.getElementById('new-staff-phone').value;
    const role = document.getElementById('new-staff-role').value;
    const pin = document.getElementById('new-staff-pin').value;
    const errEl = document.getElementById('new-staff-error');
    errEl.style.display = 'none';

    await withButtonLoading(submitBtn, 'SAVING...', async () => {
      try {
        const staff = await StaffDB.createStaff({ name, phone, role, pin });
        this.closeAddStaffModal();
        Toast.show(`✓ Added ${staff.name} (${staff.role} · ${staff.phone})`);
        await this.refreshData();
      } catch (err) {
        errEl.textContent = err.message;
        errEl.style.display = 'block';
      }
    });
  },

  openEditStaffModal(staffId) {
    if (!this.staffSession || this.staffSession.role !== 'OWNER') return;
    const list = this.staffCache.length > 0 ? this.staffCache : DEFAULT_STAFF_ACCOUNTS;
    const staff = list.find(s => String(s.id) === String(staffId));
    if (!staff) return;

    const isSelf = String(staff.id) === String(this.staffSession.id);
    const roleEl = document.getElementById('edit-staff-role');
    const roleNoteEl = document.getElementById('edit-staff-role-note');

    document.getElementById('edit-staff-old-id').value = staff.id;
    document.getElementById('edit-staff-name').value = staff.name || '';
    document.getElementById('edit-staff-phone').value = staff.phone || '';
    roleEl.value = staff.role === 'OWNER' ? 'OWNER' : 'BARTENDER';
    roleEl.disabled = isSelf;
    if (roleNoteEl) roleNoteEl.style.display = isSelf ? 'block' : 'none';
    document.getElementById('edit-staff-pin').value = '';
    document.getElementById('edit-staff-error').style.display = 'none';
    document.getElementById('edit-staff-modal').style.display = 'flex';
  },

  closeEditStaffModal() {
    document.getElementById('edit-staff-modal').style.display = 'none';
  },

  async handleEditStaff(e) {
    e.preventDefault();
    if (!this.staffSession || this.staffSession.role !== 'OWNER') return;

    const form = e.target;
    const submitBtn = form.querySelector('input[type="submit"]');
    const oldId = document.getElementById('edit-staff-old-id').value;
    const name = document.getElementById('edit-staff-name').value;
    const phone = document.getElementById('edit-staff-phone').value;
    const role = document.getElementById('edit-staff-role').value;
    const pin = document.getElementById('edit-staff-pin').value;
    const errEl = document.getElementById('edit-staff-error');
    errEl.style.display = 'none';

    await withButtonLoading(submitBtn, 'SAVING...', async () => {
      try {
        const updated = await StaffDB.updateStaff(oldId, { name, phone, role, pin }, this.staffSession.id);
        if (String(oldId) === String(this.staffSession.id)) {
          this.saveSession({
            ...this.staffSession,
            id: updated.id,
            role: updated.role,
            staffName: updated.name,
            phone: updated.phone,
            outletId: OUTLET_ID
          });
          const badge = document.getElementById('staff-role-badge');
          if (badge) {
            badge.textContent = `${updated.role}${updated.phone ? ' · ' + updated.phone : ''}`;
          }
        }
        this.closeEditStaffModal();
        Toast.show(`✓ Updated ${updated.name} (${updated.role} · ${updated.phone})`);
        await this.refreshData();
      } catch (err) {
        errEl.textContent = err.message;
        errEl.style.display = 'block';
      }
    });
  },

  async deactivateStaff(staffId, btnEl = null) {
    if (!this.staffSession || this.staffSession.role !== 'OWNER') return;
    if (!confirm('Deactivate this staff account? They will no longer be able to unlock the Staff Portal.')) return;

    await withButtonLoading(btnEl, 'UPDATING...', async () => {
      try {
        await StaffDB.deactivateStaff(staffId, this.staffSession.id);
        Toast.show('✓ Staff account deactivated.');
        await this.refreshData();
      } catch (err) {
        alert(err.message);
      }
    });
  },

  renderOwnerMembersTable() {
    const tbody = document.getElementById('owner-members-tbody');
    if (!tbody) return;

    const searchEl = document.getElementById('owner-member-search');
    const queryStr = (searchEl ? searchEl.value : '').trim().toLowerCase();
    const normQuery = normalizePhone(queryStr);

    const filtered = this.membersCache.filter(m => {
      if (!queryStr) return true;
      return (
        (m.name || '').toLowerCase().includes(queryStr) ||
        (m.phone || '').toLowerCase().includes(queryStr) ||
        (normQuery && normalizePhone(m.phone).includes(normQuery)) ||
        (m.dob && m.dob.includes(queryStr))
      );
    });

    if (filtered.length === 0) {
      tbody.innerHTML = `<tr><td colspan="6" style="text-align: center; padding: 18px; color: #707070;">No customer members match "${escapeHtml(queryStr)}".</td></tr>`;
      return;
    }

    tbody.innerHTML = filtered.map(m => {
      const daysLeft = getDaysRemaining(m.expiresAt);
      const badgeClass = m.status === 'ACTIVE' ? 'badge-active'
        : m.status === 'EXPIRING_SOON' ? 'badge-expiring'
        : m.status === 'FROZEN_GRACE' ? 'badge-frozen' : 'badge-expired';

      return `
        <tr>
          <td><b>${escapeHtml(m.name)}</b></td>
          <td style="font-variant-numeric: tabular-nums;">${escapeHtml(m.phone)}</td>
          <td style="font-variant-numeric: tabular-nums;">${escapeHtml(m.dob || '—')}</td>
          <td style="font-weight: 900; font-variant-numeric: tabular-nums;">${(m.pointsBalance || 0).toLocaleString()} PTS</td>
          <td><span class="expiry-badge ${badgeClass}" style="font-size: 0.6rem;">${m.status.replace('_', ' ')} (${daysLeft}d)</span></td>
          <td style="text-align: right;">
            <button type="button" class="quick-add-btn" style="padding: 6px 10px; min-height: 34px; font-size: 0.66rem;" onclick="BNB.StaffPortal.openEditMemberModal('${escapeHtml(m.id)}')">Edit / Delete</button>
          </td>
        </tr>
      `;
    }).join('');
  },

  openEditMemberModal(memberId) {
    if (!this.staffSession || this.staffSession.role !== 'OWNER') return;
    const member = this.membersCache.find(m => String(m.id) === String(memberId));
    if (!member) return;

    document.getElementById('edit-member-old-id').value = member.id;
    document.getElementById('edit-member-name').value = member.name || '';
    document.getElementById('edit-member-phone').value = member.phone || '';
    document.getElementById('edit-member-dob').value = member.dob || '';
    document.getElementById('edit-member-pin').value = '';
    document.getElementById('edit-member-error').style.display = 'none';
    document.getElementById('edit-member-modal').style.display = 'flex';
  },

  closeEditMemberModal() {
    document.getElementById('edit-member-modal').style.display = 'none';
  },

  async handleEditMember(e) {
    e.preventDefault();
    if (!this.staffSession || this.staffSession.role !== 'OWNER') return;

    const form = e.target;
    const submitBtn = form.querySelector('input[type="submit"]');
    const oldId = document.getElementById('edit-member-old-id').value;
    const name = document.getElementById('edit-member-name').value;
    const phone = document.getElementById('edit-member-phone').value;
    const dob = document.getElementById('edit-member-dob').value;
    const pin = document.getElementById('edit-member-pin').value;
    const errEl = document.getElementById('edit-member-error');
    errEl.style.display = 'none';

    await withButtonLoading(submitBtn, 'SAVING...', async () => {
      try {
        const res = await Loyalty.updateMember(oldId, { name, phone, dob, pin });
        if (this.selectedMemberId === oldId) {
          this.selectedMemberId = res.member.id;
        }
        this.closeEditMemberModal();
        if (res.warning) {
          Toast.show(res.warning);
        } else if (res.migratedPhone) {
          Toast.show(`✓ Updated ${res.member.name} (Migrated to ${res.member.phone} · ${res.migratedVouchers} vouchers, ${res.migratedTransactions} txns)`);
        } else {
          Toast.show(`✓ Updated member ${res.member.name}`);
        }
        await this.refreshData();
      } catch (err) {
        errEl.textContent = err.message;
        errEl.style.display = 'block';
      }
    });
  },

  async handleDeleteMember(btnEl = null) {
    if (!this.staffSession || this.staffSession.role !== 'OWNER') return;
    const oldId = document.getElementById('edit-member-old-id').value;
    const errEl = document.getElementById('edit-member-error');
    if (errEl) errEl.style.display = 'none';

    const member = this.membersCache.find(m => String(m.id) === String(oldId));
    const label = member
      ? `${member.name} (${member.phone}, ${(member.pointsBalance || 0).toLocaleString()} PTS)`
      : oldId;

    if (!confirm(`Permanently delete member ${label}? This removes their profile to free up the phone number and voids unused vouchers.`)) {
      return;
    }

    await withButtonLoading(btnEl, 'DELETING...', async () => {
      try {
        const res = await Loyalty.deleteMember(oldId);
        if (this.selectedMemberId === oldId) {
          this.selectedMemberId = null;
        }
        this.closeEditMemberModal();
        Toast.show(`✓ Deleted member ${res.name} (${res.deletedId})`);
        await this.refreshData();
      } catch (err) {
        if (errEl) {
          errEl.textContent = err.message;
          errEl.style.display = 'block';
        } else {
          alert(err.message);
        }
      }
    });
  },

  renderAuditLedger() {
    const filterEl = document.getElementById('audit-filter');
    const filter = filterEl ? filterEl.value : 'ALL';
    const tbody = document.getElementById('owner-audit-tbody');
    if (!tbody) return;

    const filtered = this.transactionsCache.filter(t => {
      if (filter === 'ALL') return true;
      if (filter === 'TRANSFER') return t.type === 'TRANSFER_IN' || t.type === 'TRANSFER_OUT';
      return t.type === filter;
    });

    if (filtered.length === 0) {
      tbody.innerHTML = `<tr><td colspan="7" style="text-align: center; color: #707070;">No audit records match filter.</td></tr>`;
      return;
    }

    tbody.innerHTML = filtered.map(t => {
      const isPos = t.pointsDelta > 0;
      const isZero = t.pointsDelta === 0;
      const cls = isZero ? '' : (isPos ? 'delta-plus' : 'delta-minus');
      const txt = isZero ? '—' : (isPos ? `+${t.pointsDelta}` : `${t.pointsDelta}`);
      const ts = new Date(t.timestamp).toLocaleString();

      return `
        <tr>
          <td>${ts}</td>
          <td><b>${escapeHtml(t.memberName)}</b></td>
          <td><span style="font-size: 0.65rem; border: 1px solid #000; padding: 2px 5px; font-weight: 700;">${escapeHtml(t.type)}</span></td>
          <td class="${cls}">${txt}</td>
          <td>${(t.balanceAfter || 0).toLocaleString()} PTS</td>
          <td>${escapeHtml(t.reference)}</td>
          <td><span style="font-size: 0.65rem; color: #595959;">${escapeHtml(t.performedBy)}</span></td>
        </tr>
      `;
    }).join('');
  },

  async runCronSimulation(btnEl = null) {
    if (!this.staffSession || this.staffSession.role !== 'OWNER') return;

    await withButtonLoading(btnEl, 'RUNNING CRON...', async () => {
      try {
        const res = await Loyalty.simulateDailyCron();
        const outBox = document.getElementById('cron-output-box');

        let log = `[CRON EXECUTED @ ${new Date(res.executedAt).toLocaleTimeString()}]\n`;
        log += `• Expiring ≤ 7 Days Detected: ${res.reminders.length} member(s)\n`;
        log += `• Day 188+ Points Reset Executed: ${res.resetMembers.length} member(s)\n`;
        if (res.alreadyExpired.length > 0) {
          log += `• Already Expired (0 PTS): ${res.alreadyExpired.join(', ')}\n`;
        }
        log += `\n`;

        res.reminders.forEach(r => {
          log += `[WHATSAPP QUEUED] ${r.memberName} (${r.phone}) — ${r.daysLeft}d left · ${r.points.toLocaleString()} PTS\n`;
        });
        res.resetMembers.forEach(r => {
          log += `[POINT WIPEOUT] ${r.memberName} — ${r.wipedPoints.toLocaleString()} PTS reset to 0\n`;
        });

        if (outBox) {
          outBox.textContent = log;
          outBox.style.display = 'block';
        }

        if (res.reminders.length > 0) {
          const preview = res.reminders[0];
          const bubble = document.getElementById('whatsapp-bubble-text');
          const targetEl = document.getElementById('whatsapp-target-info');
          const waBtn = document.getElementById('whatsapp-send-link');

          if (targetEl) targetEl.textContent = `To: ${preview.memberName} (${preview.phone})`;
          if (bubble) {
            bubble.innerHTML = `${escapeHtml(preview.message).replace(/\*(.*?)\*/g, '<b>$1</b>')}<div class="whatsapp-time">10:00 AM ✓✓</div>`;
          }
          if (waBtn) {
            waBtn.href = `https://wa.me/${encodeURIComponent(preview.waPhone)}?text=${encodeURIComponent(preview.message.replace(/\*/g, ''))}`;
            waBtn.style.display = 'inline-flex';
          }
          document.getElementById('whatsapp-modal').style.display = 'flex';
        }

        await this.refreshData();
      } catch (err) {
        alert(err.message);
      }
    });
  },

  closeWhatsappModal() {
    document.getElementById('whatsapp-modal').style.display = 'none';
  },

  setReservationFilter(filter) {
    this.reservationFilter = filter;
    this.renderReservationsTable();
  },

  renderReservationsTable() {
    this.updatePendingReservationsBadge();
    const tbody = document.getElementById('reservations-tbody');
    const countEl = document.getElementById('reservations-count');
    const errBanner = document.getElementById('reservations-error-banner');
    if (!tbody) return;

    const filterBtns = [
      ['btn-res-filter-today', 'today'],
      ['btn-res-filter-upcoming', 'upcoming'],
      ['btn-res-filter-all', 'all']
    ];
    filterBtns.forEach(([id, val]) => {
      const btn = document.getElementById(id);
      if (!btn) return;
      const isAct = this.reservationFilter === val;
      btn.style.background = isAct ? '#000000' : '#ffffff';
      btn.style.color = isAct ? '#ffffff' : '#000000';
    });

    if (errBanner) {
      if (this.reservationsLoadError) {
        errBanner.textContent = this.reservationsLoadError;
        errBanner.style.display = 'block';
      } else {
        errBanner.style.display = 'none';
      }
    }

    const todayStr = getLocalTodayDateStr();
    const filtered = this.reservationsCache.filter(r => {
      if (this.reservationFilter === 'today') return r.date === todayStr;
      if (this.reservationFilter === 'upcoming') return String(r.date || '') >= todayStr;
      return true;
    });

    if (countEl) countEl.textContent = filtered.length;

    if (filtered.length === 0) {
      tbody.innerHTML = `<tr><td colspan="8" style="text-align: center; padding: 22px; color: #707070;">No table reservations found for this filter.</td></tr>`;
      return;
    }

    const badgeStyleMap = {
      PENDING: 'background: #fff7ed; color: #9a3412; border-color: #9a3412;',
      CONFIRMED: 'background: #e8f5e9; color: #1b5e20; border-color: #2e7d32;',
      SEATED: 'background: #000000; color: #ffffff; border-color: #000000;',
      CANCELLED: 'background: #fef2f2; color: #b91c1c; border-color: #b91c1c;'
    };

    tbody.innerHTML = filtered.map(r => {
      const status = String(r.status || 'PENDING').toUpperCase();
      const badgeStyle = badgeStyleMap[status] || badgeStyleMap.PENDING;
      const timeLabel = r.timeLabel || formatTimeSlot12h(r.timeSlot);
      const waPhone = toWaMePhone(r.phoneNormalized || r.phone);
      const waMsg = `Hi ${r.name}, your table reservation at Brew & Bites (${r.id}) for ${r.pax} pax on ${r.date} at ${timeLabel} is confirmed! We look forward to hosting you.`;
      const waHref = `https://wa.me/${encodeURIComponent(waPhone)}?text=${encodeURIComponent(waMsg)}`;

      const disableConfirm = status === 'CONFIRMED' || status === 'SEATED' ? 'disabled style="padding: 6px 10px; min-height: 34px; font-size: 0.64rem; opacity: 0.4; cursor: not-allowed;"' : 'style="padding: 6px 10px; min-height: 34px; font-size: 0.64rem;"';
      const disableSeated = status === 'SEATED' || status === 'CANCELLED' ? 'disabled style="padding: 6px 10px; min-height: 34px; font-size: 0.64rem; opacity: 0.4; cursor: not-allowed;"' : 'style="padding: 6px 10px; min-height: 34px; font-size: 0.64rem;"';
      const disableCancel = status === 'CANCELLED' ? 'disabled style="padding: 6px 10px; min-height: 34px; font-size: 0.64rem; opacity: 0.4; cursor: not-allowed;"' : 'style="padding: 6px 10px; min-height: 34px; font-size: 0.64rem; border-color: #b91c1c; color: #b91c1c;"';

      return `
        <tr>
          <td style="font-variant-numeric: tabular-nums;"><b>${escapeHtml(r.id)}</b></td>
          <td><b>${escapeHtml(r.name)}</b></td>
          <td style="font-variant-numeric: tabular-nums;">${escapeHtml(r.phone)}</td>
          <td style="font-variant-numeric: tabular-nums;">${escapeHtml(r.date)} · ${escapeHtml(timeLabel)}</td>
          <td>${escapeHtml(r.pax)} Pax</td>
          <td style="max-width: 220px; color: #595959;">${escapeHtml(r.notes || '—')}</td>
          <td><span class="expiry-badge" style="font-size: 0.6rem; ${badgeStyle}">${escapeHtml(status)}</span></td>
          <td style="text-align: right;">
            <div style="display: inline-flex; gap: 6px; flex-wrap: wrap; justify-content: flex-end; align-items: center;">
              <button type="button" class="quick-add-btn" ${disableConfirm} onclick="BNB.StaffPortal.updateReservationStatus('${escapeHtml(r.id)}', 'CONFIRMED', this)">Confirm</button>
              <button type="button" class="quick-add-btn" ${disableSeated} onclick="BNB.StaffPortal.updateReservationStatus('${escapeHtml(r.id)}', 'SEATED', this)">Seated</button>
              <button type="button" class="quick-add-btn" ${disableCancel} onclick="BNB.StaffPortal.updateReservationStatus('${escapeHtml(r.id)}', 'CANCELLED', this)">Cancel</button>
              <a href="${waHref}" target="_blank" rel="noopener" class="quick-add-btn" style="padding: 6px 10px; min-height: 34px; font-size: 0.64rem; text-decoration: none; display: inline-flex; align-items: center;">WhatsApp</a>
              <button type="button" class="quick-add-btn" style="margin-left: 6px; width: 34px; min-height: 34px; padding: 0; border: 1px solid #d4d4d4; color: #595959;" aria-label="Delete reservation" onclick="BNB.StaffPortal.deleteReservation('${escapeHtml(r.id)}', '${escapeHtml(status)}', this)">&times;</button>
            </div>
          </td>
        </tr>
      `;
    }).join('');
  },

  async updateReservationStatus(reservationId, nextStatus, btnEl = null) {
    if (!this.staffSession) return;
    await withButtonLoading(btnEl, 'UPDATING...', async () => {
      try {
        await Reservations.updateStatus(reservationId, nextStatus, this.staffSession.role || 'STAFF');
        Toast.show(`✓ Reservation ${reservationId} marked ${nextStatus}`);
        await this.refreshData();
      } catch (err) {
        alert(err.message || 'Unable to update reservation status.');
      }
    });
  },

  async deleteReservation(reservationId, status, btnEl = null) {
    if (!this.staffSession) return;
    const normStatus = String(status || '').toUpperCase();
    if (normStatus !== 'SEATED' && normStatus !== 'CANCELLED') {
      if (!confirm(`This reservation is still ${normStatus}. Permanently delete ${reservationId}?`)) {
        return;
      }
    }
    await withButtonLoading(btnEl, '…', async () => {
      try {
        await Reservations.delete(reservationId);
        Toast.show(`✓ Deleted reservation ${reservationId}`);
        if (!this.reservationUnsub) {
          await this.refreshData();
        }
      } catch (err) {
        alert(err.message || 'Unable to delete reservation.');
      }
    });
  }
};

// App Router
window.BNB = {
  OUTLET_ID,
  KEYS,
  CATALOG,
  isConfigured: configured,
  Toast,
  Loyalty,
  StaffDB,
  Orders,
  Reservations,
  Cart,
  Auth,
  Checkout,
  Pages,
  CatalogUI,
  MemberPage,
  StaffPortal
};

function initRouter() {
  Auth.updateNavUserState();

  const hubSignInBtn = document.getElementById('hub-signin-btn');
  if (hubSignInBtn && Auth.getSession()) {
    hubSignInBtn.textContent = 'Open My Member Pass';
    hubSignInBtn.href = 'member.html';
  }

  const path = window.location.pathname.toLowerCase();

  if (document.getElementById('page-login-form')) {
    Pages.initLoginPage();
  } else if (document.getElementById('reserve-form')) {
    Pages.initReservePage();
  } else if (path.endsWith('register.html') || document.getElementById('page-register-form')) {
    Pages.initRegisterPage();
  } else if (path.endsWith('member.html') || document.getElementById('customer-view')) {
    MemberPage.init();
  } else if (path.endsWith('staff.html') || document.getElementById('staff-auth-gate')) {
    StaffPortal.init();
  }
}

if (document.readyState === 'loading') {
  document.addEventListener('DOMContentLoaded', initRouter);
} else {
  initRouter();
}
