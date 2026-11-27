export const firebaseConfig = {
 apiKey: "AIzaSyAcL7iEKC5-zdOj95RgrJVk_wVAkr7Slf8",
  authDomain: "brew2bitess.firebaseapp.com",
  projectId: "brew2bitess",
  storageBucket: "brew2bitess.firebasestorage.app",
  messagingSenderId: "726895302026",
  appId: "1:726895302026:web:67e0479db99936565ca473",
  measurementId: "G-9MFDGXERP1"
};

export function isFirebaseConfigured() {
  if (!firebaseConfig || !firebaseConfig.apiKey || !firebaseConfig.projectId) {
    return false;
  }
  const key = String(firebaseConfig.apiKey).trim();
  const project = String(firebaseConfig.projectId).trim();
  return Boolean(
    key &&
    project &&
    !key.startsWith('YOUR_') &&
    !project.startsWith('YOUR_')
  );
}
